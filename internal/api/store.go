package api

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// thresholdsChannel is the Postgres notification channel a threshold change
// is announced on, in the same transaction, so the stream workers reload
// their rules at once (#7).
const thresholdsChannel = "thresholds_changed"

var (
	errNotFound = errors.New("not found")
	// errNoDefault means there's no default rule, or more than one, for the
	// metric and severity an override was asked for.
	errNoDefault = errors.New("no single default rule")
	// errBusy means too many history queries are running to start another
	// before the request's deadline: 503.
	errBusy = errors.New("too many history queries running")
)

// Ward is a ward and how many patients are in it.
type Ward struct {
	Name     string `json:"name"`
	Patients int    `json:"patients"`
}

// Patient is a patient and their devices.
type Patient struct {
	ID          string   `json:"id"`
	DisplayName string   `json:"display_name"`
	Ward        *string  `json:"ward"`
	DeviceIDs   []string `json:"device_ids"`
}

// Device is a device and the patient it's assigned to.
type Device struct {
	ID        string  `json:"id"`
	PatientID *string `json:"patient_id"`
}

// Threshold is one alert rule (see the thresholds table). Source says
// whether a patient's rule is the default or their own override.
type Threshold struct {
	Metric        string    `json:"metric"`
	Severity      string    `json:"severity"`
	MinValue      *float64  `json:"min_value"`
	MaxValue      *float64  `json:"max_value"`
	WindowSeconds int32     `json:"window_seconds"`
	Source        string    `json:"source,omitempty"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// ThresholdChange is one audited edit of a patient's override.
type ThresholdChange struct {
	Metric         string    `json:"metric"`
	Severity       string    `json:"severity"`
	WindowSeconds  int32     `json:"window_seconds"`
	Action         string    `json:"action"`
	OldMin         *float64  `json:"old_min"`
	OldMax         *float64  `json:"old_max"`
	NewMin         *float64  `json:"new_min"`
	NewMax         *float64  `json:"new_max"`
	ChangedBy      string    `json:"changed_by"`
	ChangedByEmail string    `json:"changed_by_email"`
	ChangedByRole  string    `json:"changed_by_role"`
	ChangedAt      time.Time `json:"changed_at"`
}

// Aggregate is a vital's average, minimum and maximum over a bucket.
type Aggregate struct {
	Avg float64 `json:"avg"`
	Min float64 `json:"min"`
	Max float64 `json:"max"`
}

// HistoryPoint is one time bucket of a patient's telemetry. A vital with no
// readings in the bucket is null.
type HistoryPoint struct {
	T           time.Time  `json:"t"`
	Count       int64      `json:"count"`
	HeartRate   *Aggregate `json:"heart_rate"`
	SpO2        *Aggregate `json:"spo2"`
	Temperature *Aggregate `json:"temperature"`
}

// store runs the API's queries.
type store struct {
	pool *pgxpool.Pool
	// historySlots bounds the history queries running at once, which can
	// each scan a month of frames, so they can't take every pooled
	// connection from the other routes and the cache reloads.
	historySlots chan struct{}
	// slotWait is how long a history request waits for a slot.
	slotWait time.Duration
}

const (
	// maxHistoryQueries is how many history queries run at once.
	maxHistoryQueries = 2
	// historySlotWait is store.slotWait: half the request's time, so a
	// query that gets a slot still has time to run.
	historySlotWait = queryTimeout / 2
)

func newStore(pool *pgxpool.Pool) *store {
	return &store{pool: pool, historySlots: make(chan struct{}, maxHistoryQueries), slotWait: historySlotWait}
}

// wards lists the wards with patients in them, and counts the patients in
// none.
func (s *store) wards(ctx context.Context) ([]Ward, int, error) {
	rows, err := s.pool.Query(ctx, `SELECT ward, count(*) FROM patients GROUP BY ward ORDER BY ward`)
	if err != nil {
		return nil, 0, err
	}
	var wards []Ward
	unassigned := 0
	var name *string
	var n int
	_, err = pgx.ForEachRow(rows, []any{&name, &n}, func() error {
		if name == nil {
			unassigned = n
		} else {
			wards = append(wards, Ward{Name: *name, Patients: n})
		}
		return nil
	})
	return wards, unassigned, err
}

const patientColumns = `p.id, p.display_name, p.ward,
	coalesce((SELECT array_agg(d.id ORDER BY d.id) FROM devices d WHERE d.patient_id = p.id), '{}')`

func scanPatient(r pgx.CollectableRow) (Patient, error) {
	var p Patient
	return p, r.Scan(&p.ID, &p.DisplayName, &p.Ward, &p.DeviceIDs)
}

// patients lists up to limit patients in ID order, after the ID after if
// it's set: those in no ward if unassigned, else those in ward if it isn't
// empty. The query reads the primary key in order, from after: a separate
// statement for later pages, so a cached generic plan can still start there.
func (s *store) patients(ctx context.Context, ward string, unassigned bool, after *string, limit int) ([]Patient, error) {
	query := `SELECT ` + patientColumns + ` FROM patients p
		WHERE CASE WHEN $2 THEN p.ward IS NULL ELSE $1 = '' OR p.ward = $1 END`
	args := []any{ward, unassigned, limit}
	if after != nil {
		query += ` AND p.id > $4`
		args = append(args, *after)
	}
	rows, err := s.pool.Query(ctx, query+` ORDER BY p.id LIMIT $3`, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanPatient)
}

func (s *store) patient(ctx context.Context, id string) (Patient, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+patientColumns+` FROM patients p WHERE p.id = $1`, id)
	if err != nil {
		return Patient{}, err
	}
	p, err := pgx.CollectExactlyOneRow(rows, scanPatient)
	if errors.Is(err, pgx.ErrNoRows) {
		return Patient{}, errNotFound
	}
	return p, err
}

// devices lists devices, of patientID if it isn't empty.
func (s *store) devices(ctx context.Context, patientID string) ([]Device, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, patient_id FROM devices WHERE $1 = '' OR patient_id = $1 ORDER BY id`, patientID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Device, error) {
		var d Device
		return d, r.Scan(&d.ID, &d.PatientID)
	})
}

func scanThreshold(r pgx.CollectableRow) (Threshold, error) {
	var t Threshold
	var metric, severity string
	if err := r.Scan(&metric, &severity, &t.MinValue, &t.MaxValue, &t.WindowSeconds, &t.Source, &t.UpdatedAt); err != nil {
		return Threshold{}, err
	}
	t.Metric, t.Severity = apiMetric(metric), apiSeverity(severity)
	return t, nil
}

func (s *store) defaultThresholds(ctx context.Context) ([]Threshold, error) {
	rows, err := s.pool.Query(ctx, `SELECT metric, severity, min_value, max_value, window_seconds, 'default', updated_at
		FROM thresholds WHERE patient_id IS NULL AND ward IS NULL ORDER BY metric, severity, window_seconds`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanThreshold)
}

// rulesInForce is the rules in force for a patient ($1, or NULL) on a ward
// ($2, or NULL), as the stream workers merge them (#46): for each metric,
// severity and window, the patient's rule, else the ward's, else the global
// default, so each level's rules with no match below are in too.
const rulesInForce = `
	SELECT metric, severity, min_value, max_value, window_seconds, source, updated_at FROM (
		SELECT DISTINCT ON (metric, severity, window_seconds)
			metric, severity, min_value, max_value, window_seconds, updated_at,
			CASE WHEN patient_id IS NOT NULL THEN 'override' WHEN ward IS NOT NULL THEN 'ward' ELSE 'default' END AS source
		FROM thresholds
		WHERE patient_id = $1 OR ward = $2 OR (patient_id IS NULL AND ward IS NULL)
		ORDER BY metric, severity, window_seconds, patient_id IS NULL, ward IS NULL
	) r
	ORDER BY metric, severity, window_seconds`

// effectiveThresholds returns the rules in force for a patient, on their
// ward now.
func (s *store) effectiveThresholds(ctx context.Context, patientID string) ([]Threshold, error) {
	p, err := s.patient(ctx, patientID)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, rulesInForce, patientID, p.Ward)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanThreshold)
}

// wardThresholds returns the rules in force for a patient on ward with no
// rules of their own: the ward's defaults over the global ones.
func (s *store) wardThresholds(ctx context.Context, ward string) ([]Threshold, error) {
	if err := wardExists(ctx, s.pool, ward); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, rulesInForce, nil, ward)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanThreshold)
}

// wardExists returns errNotFound unless ward has a patient, or rules or
// recorded changes of its own: those stay readable after its last patient
// leaves.
func wardExists(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, ward string) error {
	var ok bool
	if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM patients WHERE ward = $1)
		OR EXISTS (SELECT 1 FROM thresholds WHERE ward = $1)
		OR EXISTS (SELECT 1 FROM threshold_changes WHERE ward = $1)`, ward).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return errNotFound
	}
	return nil
}

// scope is whose rule an edit changes: a patient's or a ward's.
type scope struct{ patientID, ward *string }

// match returns a condition selecting sc's rows, with $1 bound to the second
// result. It's a plain equality, not IS NOT DISTINCT FROM, so the thresholds
// table's unique key can serve it.
func (sc scope) match() (string, any) {
	if sc.ward != nil {
		return `ward = $1 AND patient_id IS NULL`, *sc.ward
	}
	return `patient_id = $1 AND ward IS NULL`, *sc.patientID
}

// setOverride sets a patient's own bounds for the rule with metric and
// severity (database names), keeping the default's window, records the change
// and notifies the workers, in one transaction. It returns the rule now in
// force. If the rule in force before doesn't match expect, it changes nothing
// and returns a *staleError.
func (s *store) setOverride(ctx context.Context, patientID, metric, severity string, minV, maxV *float64, expect expectation, by principal) (Threshold, error) {
	var out Threshold
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		base, err := lockPatientForEdit(ctx, tx, patientID, metric, severity)
		if err != nil {
			return err
		}
		out, err = setRule(ctx, tx, scope{patientID: &patientID}, base, minV, maxV, expect, by)
		return err
	})
	return out, err
}

// resetOverride removes a patient's override of the rule with metric and
// severity, records the change and notifies the workers. It returns the rule
// now in force, their ward's or the global default, or errNotFound if there
// was no override, or a *staleError if the override doesn't match expect.
func (s *store) resetOverride(ctx context.Context, patientID, metric, severity string, expect expectation, by principal) (Threshold, error) {
	var out Threshold
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		base, err := lockPatientForEdit(ctx, tx, patientID, metric, severity)
		if err != nil {
			return err
		}
		out, err = resetRule(ctx, tx, scope{patientID: &patientID}, base, expect, by)
		return err
	})
	return out, err
}

// setWardDefault sets ward's own bounds for the default rule with metric and
// severity, keeping its window, for every patient on the ward without an
// override of it. The ward must have a patient. It records the change and
// notifies the workers, and returns the ward's rule, or a *staleError if the
// rule in force on the ward before doesn't match expect.
func (s *store) setWardDefault(ctx context.Context, ward, metric, severity string, minV, maxV *float64, expect expectation, by principal) (Threshold, error) {
	var out Threshold
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		base, err := lockWardForEdit(ctx, tx, ward, metric, severity)
		if err != nil {
			return err
		}
		var one int
		if err := tx.QueryRow(ctx, `SELECT 1 FROM patients WHERE ward = $1 LIMIT 1`, ward).Scan(&one); errors.Is(err, pgx.ErrNoRows) {
			return errNotFound
		} else if err != nil {
			return err
		}
		out, err = setRule(ctx, tx, scope{ward: &ward}, base, minV, maxV, expect, by)
		return err
	})
	return out, err
}

// resetWardDefault removes ward's own rule with metric and severity, so the
// global default applies to its patients again, records the change and
// notifies the workers. It returns the global default, or errNotFound if the
// ward had no rule of its own, or a *staleError if it doesn't match expect.
func (s *store) resetWardDefault(ctx context.Context, ward, metric, severity string, expect expectation, by principal) (Threshold, error) {
	var out Threshold
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		base, err := lockWardForEdit(ctx, tx, ward, metric, severity)
		if err != nil {
			return err
		}
		out, err = resetRule(ctx, tx, scope{ward: &ward}, base, expect, by)
		return err
	})
	return out, err
}

// setRule upserts sc's rule replacing base, and audits the change from the
// rule in force before: sc's own, or base. If that doesn't match expect, it
// changes nothing and returns a *staleError.
func setRule(ctx context.Context, tx pgx.Tx, sc scope, base baseRule, minV, maxV *float64, expect expectation, by principal) (Threshold, error) {
	old, oldAt := base.bounds, base.updatedAt
	var cur bounds
	var curAt time.Time
	where, id := sc.match()
	err := tx.QueryRow(ctx, `SELECT min_value, max_value, updated_at FROM thresholds
		WHERE `+where+` AND metric = $2 AND severity = $3 AND window_seconds = $4`,
		id, base.metric, base.severity, base.window).Scan(&cur.min, &cur.max, &curAt)
	switch {
	case err == nil:
		old, oldAt = cur, curAt
	case !errors.Is(err, pgx.ErrNoRows):
		return Threshold{}, err
	}
	if err := expect.check(old, oldAt); err != nil {
		return Threshold{}, err
	}
	var updatedAt time.Time
	if err := tx.QueryRow(ctx, `
		INSERT INTO thresholds (patient_id, ward, metric, severity, min_value, max_value, window_seconds)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (patient_id, ward, metric, severity, window_seconds)
		DO UPDATE SET min_value = EXCLUDED.min_value, max_value = EXCLUDED.max_value, updated_at = now()
		RETURNING updated_at`,
		sc.patientID, sc.ward, base.metric, base.severity, minV, maxV, base.window).Scan(&updatedAt); err != nil {
		return Threshold{}, err
	}
	source := "override"
	if sc.ward != nil {
		source = "ward"
	}
	t := Threshold{
		Metric: apiMetric(base.metric), Severity: apiSeverity(base.severity), MinValue: minV, MaxValue: maxV,
		WindowSeconds: base.window, Source: source, UpdatedAt: updatedAt,
	}
	return t, audit(ctx, tx, sc, base, "set", old, bounds{minV, maxV}, by)
}

// resetRule deletes sc's rule replacing base, so base is in force again,
// audits the change and returns base, or errNotFound if sc had no such rule,
// or a *staleError if it doesn't match expect.
func resetRule(ctx context.Context, tx pgx.Tx, sc scope, base baseRule, expect expectation, by principal) (Threshold, error) {
	var cur bounds
	var curAt time.Time
	where, id := sc.match()
	err := tx.QueryRow(ctx, `DELETE FROM thresholds
		WHERE `+where+` AND metric = $2 AND severity = $3 AND window_seconds = $4
		RETURNING min_value, max_value, updated_at`,
		id, base.metric, base.severity, base.window).Scan(&cur.min, &cur.max, &curAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Threshold{}, errNotFound
	} else if err != nil {
		return Threshold{}, err
	}
	// Returning the error rolls the transaction back, deletion and all.
	if err := expect.check(cur, curAt); err != nil {
		return Threshold{}, err
	}
	t := Threshold{
		Metric: apiMetric(base.metric), Severity: apiSeverity(base.severity), MinValue: base.min, MaxValue: base.max,
		WindowSeconds: base.window, Source: base.source, UpdatedAt: base.updatedAt,
	}
	return t, audit(ctx, tx, sc, base, "reset", cur, base.bounds, by)
}

type bounds struct{ min, max *float64 }

// baseRule is the rule an edit's rule replaces, and is in force without it:
// for a patient, their ward's rule if it has one, else the global default;
// for a ward, the global default. Its window is the global default's, so an
// edit always replaces exactly one default.
type baseRule struct {
	bounds
	metric, severity string
	window           int32
	source           string // "ward" or "default"
	updatedAt        time.Time
}

// lockPatientForEdit locks the patient's row, so edits of one patient's
// thresholds are serialised and audited in order, and their ward's lock
// shared (see lockWard), so its rules can't change under the edit while other
// patients' edits on the ward go ahead, and returns the rule an override of
// metric and severity replaces.
func lockPatientForEdit(ctx context.Context, tx pgx.Tx, patientID, metric, severity string) (baseRule, error) {
	var ward *string
	// NO KEY UPDATE serialises edits, and holds off a ward change, without
	// blocking foreign-key checks against the row, such as a device being
	// assigned to the patient.
	err := tx.QueryRow(ctx, `SELECT ward FROM patients WHERE id = $1 FOR NO KEY UPDATE`, patientID).Scan(&ward)
	if errors.Is(err, pgx.ErrNoRows) {
		return baseRule{}, errNotFound
	} else if err != nil {
		return baseRule{}, err
	}
	def, err := globalDefault(ctx, tx, metric, severity)
	if err != nil || ward == nil {
		return def, err
	}
	if err := lockWard(ctx, tx, *ward, true); err != nil {
		return baseRule{}, err
	}
	return wardRule(ctx, tx, *ward, def)
}

// lockWardForEdit takes ward's lock, so edits of one ward's thresholds are
// serialised and audited in order, and returns the global default a ward
// rule with metric and severity replaces. A ward with no patients and no
// rules or changes of its own is errNotFound.
func lockWardForEdit(ctx context.Context, tx pgx.Tx, ward, metric, severity string) (baseRule, error) {
	if err := lockWard(ctx, tx, ward, false); err != nil {
		return baseRule{}, err
	}
	if err := wardExists(ctx, tx, ward); err != nil {
		return baseRule{}, err
	}
	return globalDefault(ctx, tx, metric, severity)
}

// lockWard takes a transaction-scoped advisory lock on ward's rules: wards
// have no row of their own to lock. Ward edits take it exclusively; patient
// edits, which only read the ward's rules, take it shared, after their
// patient's row. Ward edits take no patient rows, so the two can't deadlock.
func lockWard(ctx context.Context, tx pgx.Tx, ward string, shared bool) error {
	fn := "pg_advisory_xact_lock"
	if shared {
		fn = "pg_advisory_xact_lock_shared"
	}
	_, err := tx.Exec(ctx, `SELECT `+fn+`(hashtextextended('pulsesync.ward:' || $1, 0))`, ward)
	return err
}

// globalDefault returns the one global default rule with metric and
// severity, or errNoDefault.
func globalDefault(ctx context.Context, tx pgx.Tx, metric, severity string) (baseRule, error) {
	rows, err := tx.Query(ctx, `SELECT min_value, max_value, window_seconds, updated_at FROM thresholds
		WHERE patient_id IS NULL AND ward IS NULL AND metric = $1 AND severity = $2`, metric, severity)
	if err != nil {
		return baseRule{}, err
	}
	def, err := pgx.CollectExactlyOneRow(rows, func(r pgx.CollectableRow) (baseRule, error) {
		d := baseRule{metric: metric, severity: severity, source: "default"}
		return d, r.Scan(&d.min, &d.max, &d.window, &d.updatedAt)
	})
	if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, pgx.ErrTooManyRows) {
		return baseRule{}, errNoDefault
	}
	return def, err
}

// wardRule returns ward's rule replacing def, or def if it has none.
func wardRule(ctx context.Context, tx pgx.Tx, ward string, def baseRule) (baseRule, error) {
	r := def
	err := tx.QueryRow(ctx, `SELECT min_value, max_value, updated_at FROM thresholds
		WHERE ward = $1 AND metric = $2 AND severity = $3 AND window_seconds = $4`,
		ward, def.metric, def.severity, def.window).Scan(&r.min, &r.max, &r.updatedAt)
	switch {
	case err == nil:
		r.source = "ward"
		return r, nil
	case errors.Is(err, pgx.ErrNoRows):
		return def, nil
	}
	return baseRule{}, err
}

func audit(ctx context.Context, tx pgx.Tx, sc scope, base baseRule, action string, old, cur bounds, by principal) error {
	if _, err := tx.Exec(ctx, `INSERT INTO threshold_changes
		(patient_id, ward, metric, severity, window_seconds, action, old_min, old_max, new_min, new_max, changed_by, changed_by_email, changed_by_role)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
		sc.patientID, sc.ward, base.metric, base.severity, base.window, action, old.min, old.max, cur.min, cur.max, by.uid, by.email, string(by.role)); err != nil {
		return err
	}
	// Delivered only if the transaction commits.
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, '')`, thresholdsChannel)
	return err
}

const thresholdChangeColumns = `metric, severity, window_seconds, action, old_min, old_max, new_min, new_max, changed_by, changed_by_email, changed_by_role, changed_at`

func scanThresholdChange(r pgx.CollectableRow) (ThresholdChange, error) {
	var c ThresholdChange
	var metric, severity string
	err := r.Scan(&metric, &severity, &c.WindowSeconds, &c.Action, &c.OldMin, &c.OldMax, &c.NewMin, &c.NewMax, &c.ChangedBy, &c.ChangedByEmail, &c.ChangedByRole, &c.ChangedAt)
	c.Metric, c.Severity = apiMetric(metric), apiSeverity(severity)
	return c, err
}

func (s *store) thresholdChanges(ctx context.Context, patientID string, limit int) ([]ThresholdChange, error) {
	if _, err := s.patient(ctx, patientID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT `+thresholdChangeColumns+`
		FROM threshold_changes WHERE patient_id = $1 ORDER BY changed_at DESC, id DESC LIMIT $2`, patientID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanThresholdChange)
}

// wardThresholdChanges returns the recorded changes of ward's own rules,
// newest first.
func (s *store) wardThresholdChanges(ctx context.Context, ward string, limit int) ([]ThresholdChange, error) {
	if err := wardExists(ctx, s.pool, ward); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT `+thresholdChangeColumns+`
		FROM threshold_changes WHERE ward = $1 ORDER BY changed_at DESC, id DESC LIMIT $2`, ward, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanThresholdChange)
}

// history returns a patient's telemetry from from as bucket-wide aggregates,
// oldest first. Buckets start at from; those with no frames are left out.
// Unless byReceipt, it's the frames sent before to (the last bucket may be cut
// short by it). With byReceipt, it's the frames received before to, which may
// have been sent up to maxSkew past it (see historyQuery).
func (s *store) history(ctx context.Context, patientID string, from, to time.Time, bucket time.Duration, byReceipt bool, maxSkew time.Duration) ([]HistoryPoint, error) {
	wait := time.NewTimer(s.slotWait)
	defer wait.Stop()
	select {
	case s.historySlots <- struct{}{}:
		defer func() { <-s.historySlots }()
	case <-wait.C:
		return nil, errBusy
	case <-ctx.Done():
		return nil, errBusy
	}
	if _, err := s.patient(ctx, patientID); err != nil {
		return nil, err
	}
	args := []any{patientID, bucket, from, to}
	if byReceipt {
		// Added here, not in SQL: a plain bound lets TimescaleDB exclude
		// chunks when planning (and needs no casts to type $4).
		args = append(args, to.Add(maxSkew))
	}
	rows, err := s.pool.Query(ctx, historyQuery(byReceipt), args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (HistoryPoint, error) {
		var p HistoryPoint
		var v [9]*float64
		if err := r.Scan(&p.T, &p.Count, &v[0], &v[1], &v[2], &v[3], &v[4], &v[5], &v[6], &v[7], &v[8]); err != nil {
			return HistoryPoint{}, err
		}
		p.T = p.T.UTC()
		p.HeartRate, p.SpO2, p.Temperature = aggregate(v[0:3]), aggregate(v[3:6]), aggregate(v[6:9])
		return p, nil
	})
}

// historyQuery is history's query, with parameters patient ($1), bucket
// ($2), from ($3) and to ($4), and by receipt time the latest a frame
// received before to can have been sent ($5: to plus the maximum skew).
//
// By send time, it's the frames sent in [from, to): right for a range in the
// past, where frames sent near to that arrived after it still belong.
//
// By receipt time, for a history up to now, it's the frames received before
// to, however far ahead the device's clock: frames received after to are
// left out, and frames from a fast clock, sent after to but received before
// it, are in. So a client adding live frames received from to on counts each
// frame once. ingested_at is stamped on receipt, a moment before the frame is
// stored, so a frame received just before to may not be stored yet: it's in
// neither. The bound on sent_at keeps the query on the (patient_id, sent_at)
// index; it drops no frame received before to as long as API_MAX_SKEW is at
// least the skew persist allowed (PERSIST_MAX_SKEW; Compose sets both from
// TELEMETRY_MAX_SKEW).
func historyQuery(byReceipt bool) string {
	until := `sent_at < $4`
	if byReceipt {
		until = `sent_at < $5 AND ingested_at < $4`
	}
	return `
		SELECT time_bucket($2::interval, sent_at, origin => $3) AS t, count(*),
			avg(heart_rate_bpm), min(heart_rate_bpm), max(heart_rate_bpm),
			avg(spo2_percent), min(spo2_percent), max(spo2_percent),
			avg(temperature_celsius), min(temperature_celsius), max(temperature_celsius)
		FROM telemetry
		WHERE patient_id = $1 AND sent_at >= $3 AND ` + until + `
		GROUP BY t ORDER BY t`
}

func aggregate(v []*float64) *Aggregate {
	if v[0] == nil {
		return nil
	}
	return &Aggregate{Avg: *v[0], Min: *v[1], Max: *v[2]}
}

// directory maps devices to patients and patients to wards, for routing live
// events.
type directory struct {
	deviceToPatient map[string]string
	patientToWard   map[string]string
}

func (s *store) directory(ctx context.Context) (*directory, error) {
	d := &directory{deviceToPatient: map[string]string{}, patientToWard: map[string]string{}}
	rows, err := s.pool.Query(ctx, `SELECT id, ward FROM patients WHERE ward IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id, ward string
		if err := rows.Scan(&id, &ward); err != nil {
			rows.Close()
			return nil, err
		}
		d.patientToWard[id] = ward
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("patients: %w", err)
	}
	rows, err = s.pool.Query(ctx, `SELECT id, patient_id FROM devices WHERE patient_id IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var id, patient string
		if err := rows.Scan(&id, &patient); err != nil {
			rows.Close()
			return nil, err
		}
		d.deviceToPatient[id] = patient
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("devices: %w", err)
	}
	return d, nil
}

// errNotStaff means the user was removed from staff after the staff cache
// last loaded: 403.
var errNotStaff = errors.New("not on staff")

// unknownFollowsError lists the patients and wards a follows list named that
// don't exist: 400.
type unknownFollowsError struct{ patients, wards []string }

// Error leaves the IDs out, so logging it can't write a raw patient ID; the
// client's message comes from unknownMessage.
func (e *unknownFollowsError) Error() string {
	return fmt.Sprintf("%d unknown patients and %d unknown wards", len(e.patients), len(e.wards))
}

// lockStaff locks uid's staff row, so one user's registry changes are
// serialised, or returns errNotStaff.
func lockStaff(ctx context.Context, tx pgx.Tx, uid string) error {
	var one int
	err := tx.QueryRow(ctx, `SELECT 1 FROM staff WHERE uid = $1 FOR NO KEY UPDATE`, uid).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return errNotStaff
	}
	return err
}

// registerToken records that token, on platform (database name), belongs to
// uid, moving it from whoever had it (the app was signed in to as someone
// else), and refreshes when it was last seen. It keeps uid's
// maxTokensPerUser most recently seen tokens and drops the rest.
func (s *store) registerToken(ctx context.Context, uid, token, platform string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockStaff(ctx, tx, uid); err != nil {
			return err
		}
		// The time is taken after the lock (clock_timestamp, not now()), so
		// a registration that waited for another is still the newer one.
		if _, err := tx.Exec(ctx, `
			INSERT INTO fcm_tokens (token, user_id, platform, created_at, last_seen_at)
			VALUES ($1, $2, $3, clock_timestamp(), clock_timestamp())
			ON CONFLICT (token) DO UPDATE SET
				created_at = CASE WHEN fcm_tokens.user_id = EXCLUDED.user_id THEN fcm_tokens.created_at ELSE EXCLUDED.created_at END,
				user_id = EXCLUDED.user_id, platform = EXCLUDED.platform, last_seen_at = EXCLUDED.last_seen_at`,
			token, uid, platform); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM fcm_tokens WHERE user_id = $1 AND token NOT IN (
			SELECT token FROM fcm_tokens WHERE user_id = $1 ORDER BY last_seen_at DESC, token LIMIT $2)`,
			uid, maxTokensPerUser)
		return err
	})
}

// unregisterToken deletes token if it's uid's. Someone else's, or an unknown
// token, is left alone without saying which it was.
func (s *store) unregisterToken(ctx context.Context, uid, token string) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM fcm_tokens WHERE token = $1 AND user_id = $2`, token, uid)
	return err
}

// follows returns uid's follows, sorted bytewise as parseFollows sorts them.
func (s *store) follows(ctx context.Context, uid string) (Follows, error) {
	rows, err := s.pool.Query(ctx, `SELECT patient_id, ward FROM follows WHERE user_id = $1
		ORDER BY patient_id COLLATE "C", ward COLLATE "C"`, uid)
	if err != nil {
		return Follows{}, err
	}
	f := Follows{PatientIDs: []string{}, Wards: []string{}}
	for rows.Next() {
		var patient, ward *string
		if err := rows.Scan(&patient, &ward); err != nil {
			rows.Close()
			return Follows{}, err
		}
		if patient != nil {
			f.PatientIDs = append(f.PatientIDs, *patient)
		} else if ward != nil {
			f.Wards = append(f.Wards, *ward)
		}
	}
	return f, rows.Err()
}

// setFollows replaces uid's follows with f, whose lists must be sorted and
// without duplicates (parseFollows). Every patient must exist, and every
// ward must have a patient in it; otherwise it returns an
// *unknownFollowsError and changes nothing.
func (s *store) setFollows(ctx context.Context, uid string, f Follows) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockStaff(ctx, tx, uid); err != nil {
			return err
		}
		// KEY SHARE keeps the patients from being deleted before the
		// follows referencing them are inserted.
		rows, err := tx.Query(ctx, `SELECT id FROM patients WHERE id = ANY($1) FOR KEY SHARE`, f.PatientIDs)
		if err != nil {
			return err
		}
		found, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		var unknown unknownFollowsError
		for _, id := range f.PatientIDs {
			if !slices.Contains(found, id) {
				unknown.patients = append(unknown.patients, id)
			}
		}
		if err := tx.QueryRow(ctx, `
			SELECT coalesce(array_agg(u.ward ORDER BY u.ward COLLATE "C"), '{}') FROM unnest($1::text[]) u (ward)
			WHERE NOT EXISTS (SELECT 1 FROM patients p WHERE p.ward = u.ward)`,
			f.Wards).Scan(&unknown.wards); err != nil {
			return err
		}
		if len(unknown.patients) > 0 || len(unknown.wards) > 0 {
			return &unknown
		}
		if _, err := tx.Exec(ctx, `DELETE FROM follows WHERE user_id = $1`, uid); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO follows (user_id, patient_id) SELECT $1, unnest($2::text[])`, uid, f.PatientIDs); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO follows (user_id, ward) SELECT $1, unnest($2::text[])`, uid, f.Wards)
		return err
	})
}
