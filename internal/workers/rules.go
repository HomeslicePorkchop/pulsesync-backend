package workers

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

// minCoverage is how much of its window a windowed rule needs readings for:
// the oldest reading must be at least this fraction of the window before the
// frame being evaluated. Otherwise a patient who has just connected, or whose
// device has been silent, would be judged on one or two readings.
const minCoverage = 0.8

// Rule is one alert threshold: alert when a vital (instant rules) or its
// average over Window (windowed rules) goes below Min or above Max.
type Rule struct {
	Metric   Metric
	Severity pulsesyncv1.Severity
	// Min and Max are the bounds; either may be nil, but not both.
	Min, Max *float64
	// Window is 0 for an instant rule.
	Window time.Duration
}

// id names the rule within a patient's rules, as the thresholds table's
// unique key does: a ward's row replaces the default with the same id, and a
// patient's row replaces either.
func (r Rule) id() string {
	return string(r.Metric) + ":" + strings.ToLower(strings.TrimPrefix(r.Severity.String(), "SEVERITY_")) + ":" +
		strconv.FormatInt(int64(r.Window/time.Second), 10) + "s"
}

// breach returns the bound v crosses, if any. Bounds are exclusive: a value
// equal to a bound doesn't alert.
func (r Rule) breach(v float64) (float64, bool) {
	switch {
	case r.Min != nil && v < *r.Min:
		return *r.Min, true
	case r.Max != nil && v > *r.Max:
		return *r.Max, true
	}
	return 0, false
}

// ruleSet holds the default rules, and the merged rules of each patient whose
// rules differ: those with their own rules, or on a ward with its own.
type ruleSet struct {
	defaults []Rule
	patients map[string][]Rule
}

// newRuleSet merges the levels of rules (#46): a ward's rule replaces the
// default with the same metric, severity and window for the patients on it
// (patientWards maps them to their ward), and a patient's rule replaces
// either. A rule with no match at the level below adds to it.
func newRuleSet(defaults []Rule, wards map[string][]Rule, patientWards map[string]string, overrides map[string][]Rule) *ruleSet {
	rs := &ruleSet{defaults: defaults, patients: make(map[string][]Rule, len(patientWards)+len(overrides))}
	wardRules := make(map[string][]Rule, len(wards))
	for ward, own := range wards {
		wardRules[ward] = overlay(defaults, own)
	}
	base := func(patient string) []Rule {
		if rules, ok := wardRules[patientWards[patient]]; ok {
			return rules
		}
		return defaults
	}
	for patient, ward := range patientWards {
		if _, ok := wardRules[ward]; ok {
			rs.patients[patient] = wardRules[ward]
		}
	}
	for patient, own := range overrides {
		rs.patients[patient] = overlay(base(patient), own)
	}
	return rs
}

// overlay returns base with each rule of own replacing the one with the same
// id, and own's other rules added.
func overlay(base, own []Rule) []Rule {
	merged := make([]Rule, 0, len(base)+len(own))
	replaced := make(map[string]bool, len(own))
	for _, r := range own {
		replaced[r.id()] = true
	}
	for _, r := range base {
		if !replaced[r.id()] {
			merged = append(merged, r)
		}
	}
	return append(merged, own...)
}

func (rs *ruleSet) forPatient(patientID string) []Rule {
	if rules, ok := rs.patients[patientID]; ok {
		return rules
	}
	return rs.defaults
}

func (rs *ruleSet) len() int {
	n := len(rs.defaults)
	for _, rules := range rs.patients {
		n += len(rules)
	}
	return n
}

// thresholds caches the rules from the thresholds table, so evaluating a
// frame needs no database query. Only run reloads them after startup, so an
// older snapshot can never replace a newer one.
type thresholds struct {
	load  func(context.Context) (*ruleSet, error)
	rules atomic.Pointer[ruleSet]
	// changed asks run to reload. It holds one pending request, so a burst of
	// changes during a reload costs one more reload, not one each.
	changed chan struct{}
	m       *metrics
	log     *slog.Logger
}

// newThresholds loads the rules once. The workers can't judge any frame
// without them, so if the load fails they start from the copy that cached
// returns (#84), and run replaces it once a reload succeeds. If there's no
// usable copy either, the service stops.
func newThresholds(ctx context.Context, load func(context.Context) (*ruleSet, error), cached func(context.Context) (*ruleSet, time.Time, time.Duration, error), m *metrics, log *slog.Logger) (*thresholds, error) {
	t := &thresholds{load: load, changed: make(chan struct{}, 1), m: m, log: log}
	err := t.refresh(ctx)
	if err == nil {
		return t, nil
	}
	cacheCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rs, loadedAt, age, cacheErr := cached(cacheCtx)
	if cacheErr != nil {
		return nil, fmt.Errorf("workers: load thresholds: %w; and the cached copy: %w", err, cacheErr)
	}
	t.set(rs)
	m.thresholdErrors.Inc()
	log.Warn("loading the thresholds failed; starting from the copy cached in Redis until a reload succeeds",
		slog.Any("error", err), slog.Time("loaded_at", loadedAt), slog.Duration("age", age.Round(time.Second)), slog.Int("rules", rs.len()))
	return t, nil
}

// run reloads the rules every interval, and whenever listen hears of a
// change, until ctx is cancelled. A failed reload keeps the previous copy, so
// a database outage doesn't stop alerting.
func (t *thresholds) run(ctx context.Context, interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-t.changed:
		}
		if err := t.refresh(ctx); err != nil && ctx.Err() == nil {
			t.m.thresholdErrors.Inc()
			t.log.Warn("thresholds refresh failed; keeping the previous copy", slog.Any("error", err))
		}
	}
}

// reload asks run to reload the rules, without waiting.
func (t *thresholds) reload() {
	select {
	case t.changed <- struct{}{}:
	default: // a reload is already pending
	}
}

// thresholdsChannel is the Postgres notification channel the API announces
// threshold changes on (#12), in the same transaction as the change.
const thresholdsChannel = "thresholds_changed"

// listen has the rules reloaded as soon as a threshold change is announced,
// on a connection of its own, until ctx is cancelled. It reconnects after an
// error, reloading then too in case it missed a change; the interval reload
// in run is the fallback while it can't.
func (t *thresholds) listen(ctx context.Context, pool *pgxpool.Pool) {
	const firstBackoff = 100 * time.Millisecond
	backoff := firstBackoff
	for {
		start := time.Now()
		listened, err := t.listenOnce(ctx, pool)
		if ctx.Err() != nil {
			return
		}
		// Only a connection that lasted resets the backoff, so one dropped
		// straight after LISTEN every time can't cause a reload storm.
		if listened && time.Since(start) >= stableListen {
			backoff = firstBackoff
		}
		t.m.thresholdErrors.Inc()
		t.log.Warn("listening for threshold changes failed; reconnecting", slog.Any("error", err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, 5*time.Second)
	}
}

// stableListen is how long a listening connection must last for the next
// reconnect to start from the shortest backoff again.
const stableListen = 30 * time.Second

// listenOnce listens until the connection fails. listened reports whether it
// got as far as listening.
func (t *thresholds) listenOnce(ctx context.Context, pool *pgxpool.Pool) (listened bool, err error) {
	// A connection of its own, not one from the pool: the pool would hand
	// out an idle connection to the old primary after a failover, and its
	// check of that connection waits as long as ctx allows, for ever if the
	// old primary is frozen (#140). A new one tries each host in turn, each
	// for at most DATABASE_URL's connect_timeout, and keeps the primary.
	cfg := pool.Config().ConnConfig
	if cfg.ConnectTimeout == 0 {
		// Without one, a frozen first host would use up all of
		// listenConnectTimeout, and the second would never be tried.
		cfg.ConnectTimeout = listenPingTimeout
	}
	connectCtx, cancel := context.WithTimeout(ctx, listenConnectTimeout)
	conn, err := pgx.ConnectConfig(connectCtx, cfg)
	cancel()
	if err != nil {
		return false, err
	}
	defer func() {
		// Bounded, in case the server stopped answering.
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), listenPingTimeout)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()
	listenCtx, cancel := context.WithTimeout(ctx, listenPingTimeout)
	_, err = conn.Exec(listenCtx, "LISTEN "+thresholdsChannel)
	cancel()
	if err != nil {
		return false, err
	}
	// Changes made while not listening are picked up by this reload; after
	// that, one per notification.
	t.reload()
	return true, t.waitNotifications(ctx, conn, listenQuiet, listenPingTimeout)
}

// A server that stops answering without closing the connection (a frozen
// primary, or one cut off by the network) gives WaitForNotification no
// error, perhaps for minutes, until TCP gives up; meanwhile a failover would
// go unnoticed (#140). So after listenQuiet without a notification the
// connection is pinged, and given up if no answer comes within
// listenPingTimeout.
const (
	listenQuiet       = 15 * time.Second
	listenPingTimeout = 5 * time.Second
	// listenConnectTimeout bounds connecting, across both hosts, each tried
	// for at most connect_timeout (listenPingTimeout if DATABASE_URL has none).
	listenConnectTimeout = 15 * time.Second
)

// notifyConn is what waitNotifications uses of the listening connection.
type notifyConn interface {
	WaitForNotification(ctx context.Context) (*pgconn.Notification, error)
	Ping(ctx context.Context) error
}

// waitNotifications reloads the rules on each notification on conn until ctx
// is done or conn fails, pinging it after quiet without one; it returns why
// it stopped. A wait that times out leaves the connection usable.
func (t *thresholds) waitNotifications(ctx context.Context, conn notifyConn, quiet, pingTimeout time.Duration) error {
	for {
		waitCtx, cancel := context.WithTimeout(ctx, quiet)
		_, err := conn.WaitForNotification(waitCtx)
		cancel()
		if err == nil {
			t.m.thresholdsNotified.Inc()
			t.reload()
			continue
		}
		if ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
		err = conn.Ping(pingCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("no answer to a ping after %s without a notification: %w", quiet, err)
		}
	}
}

func (t *thresholds) refresh(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rs, err := t.load(ctx)
	if err != nil {
		return err
	}
	t.set(rs)
	return nil
}

func (t *thresholds) set(rs *ruleSet) {
	t.rules.Store(rs)
	t.m.rules.Set(float64(rs.len()))
}

func (t *thresholds) forPatient(patientID string) []Rule {
	return t.rules.Load().forPatient(patientID)
}

// metricNames maps the thresholds table's metric column to window metrics.
var metricNames = map[string]Metric{"HEART_RATE": HeartRate, "SPO2": SpO2, "TEMPERATURE": Temperature}

// thresholdRow is one row of the thresholds table. At most one of PatientID
// and Ward is set; neither is a global default.
// Its fields are exported for the cached copy in Redis (see rulesCache).
type thresholdRow struct {
	PatientID     *string  `json:"patient_id,omitempty"`
	Ward          *string  `json:"ward,omitempty"`
	Metric        string   `json:"metric"`
	Severity      string   `json:"severity"`
	Min           *float64 `json:"min,omitempty"`
	Max           *float64 `json:"max,omitempty"`
	WindowSeconds int32    `json:"window_seconds"`
}

// loadRules builds the rules from what read returns (see buildRules), and
// passes each snapshot that builds to save, for rulesCache. A failed save is
// only logged: the rules are good.
func loadRules(read func(context.Context) (thresholdSnapshot, error), save func(context.Context, thresholdSnapshot) error, maxWindow time.Duration, log *slog.Logger) func(context.Context) (*ruleSet, error) {
	return func(ctx context.Context) (*ruleSet, error) {
		snap, err := read(ctx)
		if err != nil {
			return nil, err
		}
		rs, err := buildRules(snap.Rows, snap.PatientWards, maxWindow, log)
		if err != nil {
			return nil, err
		}
		if err := save(ctx, snap); err != nil {
			log.Warn("caching the thresholds in Redis failed", slog.Any("error", err))
		}
		return rs, nil
	}
}

// readThresholds reads the thresholds table, and the wards of the patients
// on wards with rules of their own. Both come from one snapshot, so a patient
// moving ward and a ward's rules changing are seen together or not at all.
func readThresholds(pool *pgxpool.Pool) func(context.Context) (thresholdSnapshot, error) {
	return func(ctx context.Context) (thresholdSnapshot, error) {
		var table []thresholdRow
		patientWards := map[string]string{}
		err := pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `SELECT patient_id, ward, metric, severity, min_value, max_value, window_seconds FROM thresholds`)
			if err != nil {
				return err
			}
			table, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (thresholdRow, error) {
				var r thresholdRow
				return r, row.Scan(&r.PatientID, &r.Ward, &r.Metric, &r.Severity, &r.Min, &r.Max, &r.WindowSeconds)
			})
			if err != nil {
				return err
			}
			rows, err = tx.Query(ctx, `SELECT id, ward FROM patients
				WHERE ward IN (SELECT ward FROM thresholds WHERE ward IS NOT NULL)`)
			if err != nil {
				return err
			}
			for rows.Next() {
				var id, ward string
				if err := rows.Scan(&id, &ward); err != nil {
					rows.Close()
					return err
				}
				patientWards[id] = ward
			}
			return rows.Err()
		})
		if err != nil {
			return thresholdSnapshot{}, err
		}
		return thresholdSnapshot{LoadedAt: time.Now(), Rows: table, PatientWards: patientWards}, nil
	}
}

// buildRules turns threshold rows into rules. A row that can't be evaluated
// is skipped and logged on every load until it's fixed: an unknown metric or
// severity, a row the thresholds table's constraints wouldn't allow (see
// tableAllows), or a windowed rule longer than the windows the workers keep
// (maxWindow). A skipped ward or patient row leaves the rule it would replace
// in force. Every vital must keep a global default CRITICAL rule, or the load
// fails: an empty or broken table would otherwise mean no alerts at all,
// silently. patientWards maps patients to their wards (see newRuleSet).
func buildRules(table []thresholdRow, patientWards map[string]string, maxWindow time.Duration, log *slog.Logger) (*ruleSet, error) {
	var defaults []Rule
	wards := map[string][]Rule{}
	overrides := map[string][]Rule{}
	for _, row := range table {
		metric, okMetric := metricNames[row.Metric]
		severity, okSeverity := pulsesyncv1.Severity_value["SEVERITY_"+row.Severity]
		r := Rule{
			Metric: metric, Severity: pulsesyncv1.Severity(severity),
			Min: row.Min, Max: row.Max,
			Window: time.Duration(row.WindowSeconds) * time.Second,
		}
		attrs := []any{slog.String("metric", row.Metric), slog.String("severity", row.Severity), slog.Int("window_seconds", int(row.WindowSeconds))}
		switch {
		case row.PatientID != nil:
			attrs = append(attrs, slog.String("patient_id", *row.PatientID), slog.String("instead", "the ward's or the default rule applies"))
		case row.Ward != nil:
			attrs = append(attrs, slog.String("ward", *row.Ward), slog.String("instead", "the default applies"))
		}
		switch {
		case !okMetric || !okSeverity || r.Severity == pulsesyncv1.Severity_SEVERITY_UNSPECIFIED || (r.Min == nil && r.Max == nil):
			log.Error("threshold skipped: unknown metric or severity, or no bounds", attrs...)
			continue
		case !tableAllows(row):
			log.Error("threshold skipped: its bounds, window or scope break the thresholds table's constraints", attrs...)
			continue
		case r.Window > maxWindow:
			log.Error("threshold skipped: its window is longer than WORKERS_WINDOW", append(attrs, slog.Duration("max_window", maxWindow))...)
			continue
		}
		switch {
		case row.PatientID != nil:
			overrides[*row.PatientID] = append(overrides[*row.PatientID], r)
		case row.Ward != nil:
			wards[*row.Ward] = append(wards[*row.Ward], r)
		default:
			defaults = append(defaults, r)
		}
	}
	for name, m := range metricNames {
		if !slices.ContainsFunc(defaults, func(r Rule) bool {
			return r.Metric == m && r.Severity == pulsesyncv1.Severity_SEVERITY_CRITICAL
		}) {
			return nil, fmt.Errorf("thresholds: no default CRITICAL rule for %s (is migration 000003 applied?)", name)
		}
	}
	return newRuleSet(defaults, wards, patientWards, overrides), nil
}

// tableAllows checks a row against the thresholds table's constraints
// (migrations 000001 and 000006), which a copy cached in Redis need not meet
// (#84): min below max, a window of 0 or more, and not both a patient and a
// ward, which is 1 to 128 characters. It also wants finite bounds, which the
// table doesn't enforce (Postgres takes NaN and infinity) but the API does:
// a NaN bound never alerts, so such a row, from either source, is skipped,
// and a default with one fails the load.
func tableAllows(row thresholdRow) bool {
	finite := func(v *float64) bool { return v == nil || (!math.IsNaN(*v) && !math.IsInf(*v, 0)) }
	switch {
	case !finite(row.Min) || !finite(row.Max):
		return false
	case row.Min != nil && row.Max != nil && *row.Min >= *row.Max:
		return false
	case row.WindowSeconds < 0:
		return false
	case row.PatientID != nil && row.Ward != nil:
		return false
	case row.Ward != nil && (*row.Ward == "" || utf8.RuneCountInString(*row.Ward) > 128):
		return false
	}
	return true
}

// breach is a rule a frame broke.
type breach struct {
	frame     *pulsesyncv1.TelemetryFrame
	rule      Rule
	value     float64 // the reading, or the window's average
	threshold float64
}

// alertIDs derives alert IDs from the patient, the rule and the frame that
// triggered the alert, with HMAC-SHA256 under a key the workers share.
// Evaluating the same frame again (a redelivery) gives the same ID, so the
// alert service (#10) can drop the repeat; the key keeps an ID, which is
// logged, from being brute-forced back to the patient and device IDs.
type alertIDs struct{ key []byte }

// newAlertIDs keys alert IDs with a key derived from LOG_HASH_KEY, which
// every worker shares, so they never share a key with the logger's hashes.
// Rotating LOG_HASH_KEY changes the ID a redelivered frame gets. If it's
// unset (the logger then warns and uses a random key), each worker uses a
// random key too, so a frame redelivered to another worker gets a different
// ID and its alert may reach caregivers twice.
func newAlertIDs(key config.Secret) alertIDs {
	if len(key) == 0 {
		key = make([]byte, 32)
		_, _ = rand.Read(key)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("pulsesync/alert-id/v1"))
	return alertIDs{key: mac.Sum(nil)}
}

func (k alertIDs) of(b breach) string {
	f := b.frame
	mac := hmac.New(sha256.New, k.key)
	mac.Write([]byte("alert|" + f.GetPatientId() + "|" + b.rule.id() + "|" + f.GetDeviceId() + "|" +
		strconv.FormatUint(uint64(f.GetSeq()), 10) + "|" + strconv.FormatInt(f.GetSentAt().AsTime().UnixNano(), 10)))
	return hex.EncodeToString(mac.Sum(nil)[:16])
}

// conditionKey is the Redis key that marks a patient's open condition for a
// rule (see Windows.claimConditions).
func conditionKey(patientID string, r Rule) string {
	return "alert:{" + patientID + "}:" + r.id()
}

// parseConditionKey returns the patient and rule (without bounds) a
// condition key names.
func parseConditionKey(k string) (patientID string, r Rule, ok bool) {
	rest, ok := strings.CutPrefix(k, "alert:{")
	if !ok {
		return "", Rule{}, false
	}
	patientID, id, ok := strings.Cut(rest, "}:")
	parts := strings.Split(id, ":")
	if !ok || patientID == "" || len(parts) != 3 {
		return "", Rule{}, false
	}
	severity, okSeverity := pulsesyncv1.Severity_value["SEVERITY_"+strings.ToUpper(parts[1])]
	seconds, err := strconv.ParseInt(strings.TrimSuffix(parts[2], "s"), 10, 64)
	r = Rule{Metric: Metric(parts[0]), Severity: pulsesyncv1.Severity(severity), Window: time.Duration(seconds) * time.Second}
	if _, okMetric := metricEnums[r.Metric]; !okMetric || !okSeverity || r.Severity == pulsesyncv1.Severity_SEVERITY_UNSPECIFIED || err != nil || seconds < 0 || r.id() != id {
		return "", Rule{}, false
	}
	return patientID, r, true
}

// windowQuery asks for a patient's readings of a metric arriving from From to
// To, inclusive.
type windowQuery struct {
	PatientID string
	Metric    Metric
	From, To  time.Time
}

// claim asks to publish an alert for a breach of the condition at key.
type claim struct {
	key, alertID string
}

// claimPolicy says when a claim on an open condition is granted anyway.
type claimPolicy struct {
	// clearAfter is how long a condition stays open without a breaching
	// frame; until then repeat breaches are suppressed.
	clearAfter time.Duration
	// takeOver is how long an alert may stay claimed but unpublished before
	// a later breach replaces it: its worker died or shut down before Kafka
	// acknowledged it.
	takeOver time.Duration
	// renotify is how long after an alert a still-open condition alerts again.
	renotify time.Duration
}

// outgoing is an alert to publish and the claim it holds.
type outgoing struct {
	alert *pulsesyncv1.Alert
	claim claim
}

// rules evaluates frames against each patient's thresholds and returns the
// alerts to publish.
type rules struct {
	thresholds interface{ forPatient(string) []Rule }
	read       func(context.Context, []windowQuery) ([][]Sample, error)
	claim      func(context.Context, []claim, claimPolicy) ([]granted, error)
	ids        alertIDs
	policy     claimPolicy
	// maxAge is the oldest a frame's arrival may be, when it's evaluated, to
	// raise an alert.
	maxAge time.Duration
	now    func() time.Time
	m      *metrics
}

// evaluate checks every frame against its patient's rules; consumedAt is the
// worker's clock when the batch was polled (consumed_at), and frames' arrival
// times are capped at it as Windows.Add capped them. Every frame is
// evaluated, not only new ones: a frame whose window write looked like a
// redelivery may never have been evaluated. Frames that arrived more than
// maxAge before evaluation (a backlog, or a batch held up by retries) raise
// no alerts. Breaches of an open condition are suppressed (see
// Windows.claimConditions). Besides the alerts it returns the AlertCleared of
// each condition that had closed before a breach reopened it, and the closer
// hadn't reached. It's safe to repeat after an error.
func (e *rules) evaluate(ctx context.Context, frames []*pulsesyncv1.TelemetryFrame, consumedAt time.Time) ([]outgoing, []*pulsesyncv1.AlertCleared, error) {
	now := e.now()
	var breaches []breach
	var queries []windowQuery
	type pending struct {
		frame *pulsesyncv1.TelemetryFrame
		rule  Rule
		at    time.Time
		query int
	}
	var windowed []pending
	late := 0
	for _, f := range frames {
		at := arrival(f, consumedAt)
		if now.Sub(at) > e.maxAge {
			late++
			continue
		}
		rules := e.thresholds.forPatient(f.GetPatientId())
		for _, r := range readings(f) {
			longest := time.Duration(0)
			for _, rule := range rules {
				if rule.Metric != r.metric {
					continue
				}
				if rule.Window == 0 {
					if threshold, ok := rule.breach(r.value); ok {
						breaches = append(breaches, breach{f, rule, r.value, threshold})
					}
					continue
				}
				windowed = append(windowed, pending{f, rule, at, len(queries)})
				longest = max(longest, rule.Window)
			}
			if longest > 0 {
				queries = append(queries, windowQuery{f.GetPatientId(), r.metric, at.Add(-longest), at})
			}
		}
	}
	if len(queries) > 0 {
		results, err := e.read(ctx, queries)
		if err != nil {
			return nil, nil, err
		}
		for _, p := range windowed {
			if avg, ok := average(results[p.query], p.at, p.rule.Window); ok {
				if threshold, ok := p.rule.breach(avg); ok {
					breaches = append(breaches, breach{p.frame, p.rule, avg, threshold})
				}
			}
		}
	}
	if len(breaches) == 0 {
		e.m.late.Add(float64(late))
		return nil, nil, nil
	}

	// A frame delivered twice in one batch breaches twice with the same
	// claim; claim it once.
	claims := make([]claim, 0, len(breaches))
	unique := breaches[:0]
	seen := make(map[claim]bool, len(breaches))
	for _, b := range breaches {
		c := claim{conditionKey(b.frame.GetPatientId(), b.rule), e.ids.of(b)}
		if seen[c] {
			continue
		}
		seen[c] = true
		claims = append(claims, c)
		unique = append(unique, b)
	}
	send, err := e.claim(ctx, claims, e.policy)
	if err != nil {
		return nil, nil, err
	}
	e.m.late.Add(float64(late))
	detectedAt := timestamppb.New(now)
	var out []outgoing
	var cleared []*pulsesyncv1.AlertCleared
	for i, b := range unique {
		if !send[i].ok {
			e.m.suppressed.Inc()
			continue
		}
		if send[i].closed != "" {
			cleared = append(cleared, newCleared(b.frame.GetPatientId(), b.rule, send[i].closed, send[i].at))
		}
		out = append(out, outgoing{newAlert(b, claims[i].alertID, timestamppb.New(consumedAt), detectedAt), claims[i]})
	}
	return out, cleared, nil
}

// average returns the mean of the readings that arrived in the window ending
// at at, if they cover at least minCoverage of it.
func average(samples []Sample, at time.Time, window time.Duration) (float64, bool) {
	from := at.Add(-window)
	var sum float64
	n := 0
	var oldest time.Time
	for _, s := range samples {
		if s.At.Before(from) || s.At.After(at) {
			continue
		}
		if n == 0 || s.At.Before(oldest) {
			oldest = s.At
		}
		sum += s.Value
		n++
	}
	if n == 0 || at.Sub(oldest) < time.Duration(minCoverage*float64(window)) {
		return 0, false
	}
	return sum / float64(n), true
}

var metricEnums = map[Metric]pulsesyncv1.Metric{
	HeartRate:   pulsesyncv1.Metric_METRIC_HEART_RATE,
	SpO2:        pulsesyncv1.Metric_METRIC_SPO2,
	Temperature: pulsesyncv1.Metric_METRIC_TEMPERATURE,
}

func newAlert(b breach, id string, consumedAt, detectedAt *timestamppb.Timestamp) *pulsesyncv1.Alert {
	a := &pulsesyncv1.Alert{
		AlertId:   id,
		PatientId: b.frame.GetPatientId(),
		Metric:    metricEnums[b.rule.Metric],
		Value:     b.value,
		Threshold: b.threshold,
		Severity:  b.rule.Severity,
		Hops: &pulsesyncv1.HopTimestamps{
			SentAt:     b.frame.GetSentAt(),
			IngestedAt: b.frame.GetIngestedAt(),
			ConsumedAt: consumedAt,
			DetectedAt: detectedAt,
		},
	}
	if b.rule.Window > 0 {
		a.Window = durationpb.New(b.rule.Window)
	}
	return a
}

// newCleared says the condition of patientID's rule r, whose latest alert is
// alertID, closed at at.
func newCleared(patientID string, r Rule, alertID string, at time.Time) *pulsesyncv1.AlertCleared {
	c := &pulsesyncv1.AlertCleared{
		AlertId:   alertID,
		PatientId: patientID,
		Metric:    metricEnums[r.Metric],
		Severity:  r.Severity,
		ClearedAt: timestamppb.New(at),
	}
	if r.Window > 0 {
		c.Window = durationpb.New(r.Window)
	}
	return c
}
