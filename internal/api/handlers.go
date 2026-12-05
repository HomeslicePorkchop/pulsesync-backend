package api

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	// maxHistoryRange is the longest history query: the telemetry table keeps
	// 30 days.
	maxHistoryRange = 31 * 24 * time.Hour
	// maxHistoryPoints bounds a history response, whatever the bucket.
	maxHistoryPoints = 1500
	// queryTimeout bounds a request's database work.
	queryTimeout = 10 * time.Second
)

// historyBuckets are the bucket widths chosen automatically, narrowest first.
var historyBuckets = []time.Duration{
	time.Second, 5 * time.Second, 10 * time.Second, 30 * time.Second,
	time.Minute, 5 * time.Minute, 15 * time.Minute, time.Hour,
}

// handlers serves the REST API.
type handlers struct {
	store *store
	now   func() time.Time
	// maxSkew is how far a frame's sent_at may be from its ingested_at
	// (Config.MaxSkew): how far past now a history up to now can reach.
	maxSkew time.Duration
	m       *metrics
	log     *slog.Logger
}

// routes registers the REST API and the live feed on a new mux and returns
// it with the patterns registered, which the OpenAPI spec must match.
func routes(h *handlers, auth *authenticator, live http.Handler, m *metrics) (http.Handler, []string) {
	mux := http.NewServeMux()
	var patterns []string
	handle := func(pattern string, fn http.HandlerFunc) {
		mux.Handle(pattern, auth.requireAuth(fn))
		patterns = append(patterns, pattern)
	}
	handle("GET /v1/me", h.me)
	handle("POST /v1/me/fcm-tokens", h.registerToken)
	handle("DELETE /v1/me/fcm-tokens", h.unregisterToken)
	handle("GET /v1/me/follows", h.follows)
	handle("PUT /v1/me/follows", h.setFollows)
	handle("POST /v1/me/alert-receipts", h.alertReceipts)
	handle("GET /v1/wards", h.wards)
	handle("GET /v1/wards/{ward}/thresholds", h.wardThresholds)
	handle("PUT /v1/wards/{ward}/thresholds/{metric}/{severity}", requireRole(clinician, h.setWardThreshold))
	handle("DELETE /v1/wards/{ward}/thresholds/{metric}/{severity}", requireRole(clinician, h.resetWardThreshold))
	handle("GET /v1/wards/{ward}/thresholds/changes", h.wardThresholdChanges)
	handle("GET /v1/patients", h.patients)
	handle("GET /v1/patients/{id}", h.patient)
	handle("GET /v1/devices", h.devices)
	handle("GET /v1/thresholds/defaults", h.defaultThresholds)
	handle("GET /v1/patients/{id}/thresholds", h.thresholds)
	handle("PUT /v1/patients/{id}/thresholds/{metric}/{severity}", requireRole(clinician, h.setThreshold))
	handle("DELETE /v1/patients/{id}/thresholds/{metric}/{severity}", requireRole(clinician, h.resetThreshold))
	handle("GET /v1/patients/{id}/thresholds/changes", h.thresholdChanges)
	handle("GET /v1/patients/{id}/telemetry", h.history)
	handle("GET /v1/patients/{id}/alerts", h.alerts)
	// The live feed authenticates with its first message (see live.go).
	mux.Handle(liveRoute, live)
	patterns = append(patterns, liveRoute)
	return instrument(mux, m), patterns
}

// liveRoute is the live feed's pattern; it authenticates in the WebSocket.
const liveRoute = "GET /v1/live"

// instrument counts requests and their durations by route pattern.
func instrument(next http.Handler, m *metrics) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(sw, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		m.requests.WithLabelValues(route, strconv.Itoa(sw.code)).Inc()
		// A live feed request lasts as long as its connection.
		if route != liveRoute {
			m.requestDuration.With(prometheus.Labels{"route": route}).Observe(time.Since(start).Seconds())
		}
	})
}

type statusWriter struct {
	http.ResponseWriter
	code int
}

func (w *statusWriter) WriteHeader(code int) {
	w.code = code
	w.ResponseWriter.WriteHeader(code)
}

// Unwrap lets http.ResponseController reach the connection, which the
// WebSocket upgrade needs.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError replies with {"error": code, "message": message}.
func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]string{"error": code, "message": message})
}

// fail replies to a failed query: 404 for errNotFound, 500 otherwise.
func (h *handlers) fail(w http.ResponseWriter, r *http.Request, err error, what string) {
	var unknown *unknownFollowsError
	var stale *staleError
	switch {
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, "not_found", what+" not found")
	case errors.Is(err, errBusy):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "busy", "too many history requests at once; try again")
	case errors.Is(err, errTooManyReceipts):
		w.Header().Set("Retry-After", "60")
		writeError(w, http.StatusTooManyRequests, "too_many_receipts", "too many alert receipts in the last hour; try again later")
	case errors.Is(err, errNotStaff):
		writeError(w, http.StatusForbidden, "forbidden", "this user isn't allowed to use the API")
	case errors.As(err, &unknown):
		writeError(w, http.StatusBadRequest, "unknown_follows", unknownMessage(unknown))
	case errors.As(err, &stale):
		writeError(w, http.StatusConflict, "stale_threshold", stale.message())
	case errors.Is(err, errNoDefault):
		writeError(w, http.StatusConflict, "no_default", "there must be exactly one default rule for this metric and severity to override")
	default:
		h.log.Error("request failed", slog.String("route", r.Pattern), slog.Any("error", err))
		writeError(w, http.StatusInternalServerError, "internal", "something went wrong")
	}
}

// countEdit counts a threshold edit's outcome (see api_threshold_edits_total),
// given the error it failed with, if any. Other failures aren't counted.
func (h *handlers) countEdit(action string, err error) {
	var stale *staleError
	outcome := "conditional"
	switch {
	case errors.Is(err, errUnconditional):
		outcome = "unconditional"
	case errors.As(err, &stale):
		outcome = "stale"
	case err != nil:
		return
	}
	h.m.thresholdEdits.WithLabelValues(action, outcome).Inc()
}

func queryCtx(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), queryTimeout)
}

func (h *handlers) me(w http.ResponseWriter, r *http.Request) {
	p := principalFrom(r.Context())
	writeJSON(w, http.StatusOK, map[string]string{"uid": p.uid, "email": p.email, "role": string(p.role)})
}

func (h *handlers) registerToken(w http.ResponseWriter, r *http.Request) {
	token, platform, err := parseRegistration(r.Body, true)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_token_registration", err.Error())
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	if err := h.store.registerToken(ctx, principalFrom(r.Context()).uid, token, platform); err != nil {
		h.fail(w, r, err, "")
		return
	}
	h.m.registryChanges.WithLabelValues("register").Inc()
	w.WriteHeader(http.StatusNoContent)
}

// unregisterToken answers 204 whether or not the token was the user's, so it
// can't be used to find out whose a token is.
func (h *handlers) unregisterToken(w http.ResponseWriter, r *http.Request) {
	token, _, err := parseRegistration(r.Body, false)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_token_registration", err.Error())
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	if err := h.store.unregisterToken(ctx, principalFrom(r.Context()).uid, token); err != nil {
		h.fail(w, r, err, "")
		return
	}
	h.m.registryChanges.WithLabelValues("unregister").Inc()
	w.WriteHeader(http.StatusNoContent)
}

func (h *handlers) follows(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := queryCtx(r)
	defer cancel()
	f, err := h.store.follows(ctx, principalFrom(r.Context()).uid)
	if err != nil {
		h.fail(w, r, err, "")
		return
	}
	writeJSON(w, http.StatusOK, f)
}

func (h *handlers) setFollows(w http.ResponseWriter, r *http.Request) {
	f, err := parseFollows(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_follows", err.Error())
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	if err := h.store.setFollows(ctx, principalFrom(r.Context()).uid, f); err != nil {
		h.fail(w, r, err, "")
		return
	}
	h.m.registryChanges.WithLabelValues("follows").Inc()
	writeJSON(w, http.StatusOK, Follows{PatientIDs: nonNil(f.PatientIDs), Wards: nonNil(f.Wards)})
}

// alertReceipts records when alerts reached the signed-in user's phone
// (#52). It answers 204 for every well-formed batch, whatever its alert IDs:
// the app drops a batch answered 400 or 422 for good, and retries anything
// else.
func (h *handlers) alertReceipts(w http.ResponseWriter, r *http.Request) {
	receipts, ignored, err := parseReceipts(r.Body, h.now())
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_receipts", err.Error())
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	stored, err := h.store.storeReceipts(ctx, principalFrom(r.Context()).uid, receipts)
	if err != nil {
		if errors.Is(err, errTooManyReceipts) {
			h.m.alertReceipts.WithLabelValues("capped").Add(float64(len(receipts)))
		}
		h.fail(w, r, err, "")
		return
	}
	countReceipts(h.m, len(receipts), stored, ignored)
	w.WriteHeader(http.StatusNoContent)
}

// unknownMessage names the first few unknown patients and wards.
func unknownMessage(e *unknownFollowsError) string {
	const show = 5
	list := func(what string, ids []string) string {
		if len(ids) == 0 {
			return ""
		}
		more := ""
		if len(ids) > show {
			ids, more = ids[:show], fmt.Sprintf(" and %d more", len(ids)-show)
		}
		return fmt.Sprintf("%s %s%s", what, strings.Join(ids, ", "), more)
	}
	parts := slices.DeleteFunc([]string{list("no such patients:", e.patients), list("no patients in wards:", e.wards)}, func(s string) bool { return s == "" })
	return strings.Join(parts, "; ")
}

func (h *handlers) wards(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := queryCtx(r)
	defer cancel()
	wards, unassigned, err := h.store.wards(ctx)
	if err != nil {
		h.fail(w, r, err, "")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"wards": nonNil(wards), "unassigned": unassigned})
}

func (h *handlers) patients(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	unassigned, msg := patientsFilter(q)
	if msg != "" {
		writeError(w, http.StatusBadRequest, "invalid_filter", msg)
		return
	}
	limit, ok := patientsLimit(w, q)
	if !ok {
		return
	}
	after, ok := parsePatientCursor(q.Get("after"))
	if !ok {
		writeError(w, http.StatusBadRequest, "invalid_cursor", "after must be a next value from an earlier page")
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	// One more than the page, to tell whether there's another.
	patients, err := h.store.patients(ctx, q.Get("ward"), unassigned, after, limit+1)
	if err != nil {
		h.fail(w, r, err, "")
		return
	}
	var next *string
	if len(patients) > limit {
		patients = patients[:limit]
		c := patientCursor(patients[limit-1].ID)
		next = &c
	}
	writeJSON(w, http.StatusOK, map[string]any{"patients": nonNil(patients), "next": next})
}

// maxPatientsPage is the most patients one GET /v1/patients returns, and
// the default (#64): clients that don't page get whole wards of up to that
// many, and next says when there are more.
const maxPatientsPage = 1000

// patientsLimit reads the limit of a patients request: by default and at
// most maxPatientsPage.
func patientsLimit(w http.ResponseWriter, q url.Values) (int, bool) {
	v := q.Get("limit")
	if v == "" {
		return maxPatientsPage, true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > maxPatientsPage {
		writeError(w, http.StatusBadRequest, "invalid_limit", fmt.Sprintf("limit must be a whole number from 1 to %d", maxPatientsPage))
		return 0, false
	}
	return n, true
}

// patientCursor encodes the last patient ID of a page for a reply's next,
// base64url-encoded so clients treat it as opaque. The ID follows a prefix,
// so even an empty ID gives a cursor, never the empty after of a first page.
func patientCursor(id string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(patientCursorPrefix + id))
}

const patientCursorPrefix = "p:"

// parsePatientCursor decodes a request's after, which must be a
// patientCursor from an earlier reply, holding an ID Postgres can store. It
// returns nil if v is empty.
func parsePatientCursor(v string) (id *string, ok bool) {
	if v == "" {
		return nil, true
	}
	b, err := base64.RawURLEncoding.DecodeString(v)
	if err != nil {
		return nil, false
	}
	s, found := strings.CutPrefix(string(b), patientCursorPrefix)
	if !found || !storable(s) {
		return nil, false
	}
	return &s, true
}

// storable reports whether s is text Postgres can hold: valid UTF-8, without
// NUL. Postgres refuses anything else as a query parameter, which would be a
// 500; no row can hold it, so it matches nothing.
func storable(s string) bool {
	return utf8.ValidString(s) && strings.IndexByte(s, 0) < 0
}

// patientParam reads the patient ID in the path. One no patient can have is
// 404, like an unknown patient, before it reaches the database.
func patientParam(w http.ResponseWriter, r *http.Request) (string, bool) {
	id := r.PathValue("id")
	if !storable(id) {
		writeError(w, http.StatusNotFound, "not_found", "patient not found")
		return "", false
	}
	return id, true
}

// patientsFilter reads unassigned (true or false; by default false) from a
// patients request, which can't be true alongside ward. It returns a message
// for the client if they're invalid.
func patientsFilter(q url.Values) (unassigned bool, msg string) {
	if !storable(q.Get("ward")) {
		return false, "ward must be UTF-8 text without NUL"
	}
	switch q.Get("unassigned") {
	case "", "false":
		return false, ""
	case "true":
		if q.Has("ward") {
			return false, "unassigned=true can't be combined with ward"
		}
		return true, ""
	default:
		return false, "unassigned must be true or false"
	}
}

func (h *handlers) patient(w http.ResponseWriter, r *http.Request) {
	id, ok := patientParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	p, err := h.store.patient(ctx, id)
	if err != nil {
		h.fail(w, r, err, "patient")
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (h *handlers) devices(w http.ResponseWriter, r *http.Request) {
	patient := r.URL.Query().Get("patient")
	if !storable(patient) {
		writeError(w, http.StatusBadRequest, "invalid_filter", "patient must be UTF-8 text without NUL")
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	devices, err := h.store.devices(ctx, patient)
	if err != nil {
		h.fail(w, r, err, "")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"devices": nonNil(devices)})
}

func (h *handlers) defaultThresholds(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := queryCtx(r)
	defer cancel()
	ts, err := h.store.defaultThresholds(ctx)
	if err != nil {
		h.fail(w, r, err, "")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"thresholds": nonNil(ts)})
}

func (h *handlers) thresholds(w http.ResponseWriter, r *http.Request) {
	id, ok := patientParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	ts, err := h.store.effectiveThresholds(ctx, id)
	if err != nil {
		h.fail(w, r, err, "patient")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"thresholds": nonNil(ts)})
}

// ruleParams reads and checks the metric and severity in the path, and
// returns their database names.
func ruleParams(w http.ResponseWriter, r *http.Request) (metric, severity string, ok bool) {
	metric, okMetric := metricsByName[r.PathValue("metric")]
	severity, okSeverity := severitiesByName[r.PathValue("severity")]
	if !okMetric || !okSeverity {
		writeError(w, http.StatusNotFound, "not_found", "metric must be heart_rate, spo2 or temperature, and severity warning or critical")
		return "", "", false
	}
	return metric, severity, true
}

func (h *handlers) setThreshold(w http.ResponseWriter, r *http.Request) {
	metric, severity, ok := ruleParams(w, r)
	if !ok {
		return
	}
	e, err := parseEdit(r.Body, metric)
	if err != nil {
		h.countEdit("set", err)
		writeError(w, http.StatusBadRequest, "invalid_threshold", err.Error())
		return
	}
	id, ok := patientParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	t, err := h.store.setOverride(ctx, id, metric, severity, e.MinValue, e.MaxValue, e.expect, principalFrom(r.Context()))
	h.countEdit("set", err)
	if err != nil {
		h.fail(w, r, err, "patient")
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (h *handlers) resetThreshold(w http.ResponseWriter, r *http.Request) {
	metric, severity, ok := ruleParams(w, r)
	if !ok {
		return
	}
	expect, err := parseExpectation(r.URL.Query())
	if err != nil {
		h.countEdit("reset", err)
		writeError(w, http.StatusBadRequest, "invalid_threshold", err.Error())
		return
	}
	id, ok := patientParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	t, err := h.store.resetOverride(ctx, id, metric, severity, expect, principalFrom(r.Context()))
	h.countEdit("reset", err)
	if err != nil {
		h.fail(w, r, err, "patient or override")
		return
	}
	writeJSON(w, http.StatusOK, t)
}

// listLimit reads the limit of a request for a list of changes or alerts:
// by default 50, at most 500.
func listLimit(w http.ResponseWriter, r *http.Request) (int, bool) {
	v := r.URL.Query().Get("limit")
	if v == "" {
		return 50, true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 500 {
		writeError(w, http.StatusBadRequest, "invalid_limit", "limit must be a whole number from 1 to 500")
		return 0, false
	}
	return n, true
}

func (h *handlers) thresholdChanges(w http.ResponseWriter, r *http.Request) {
	limit, ok := listLimit(w, r)
	if !ok {
		return
	}
	id, ok := patientParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	changes, err := h.store.thresholdChanges(ctx, id, limit)
	if err != nil {
		h.fail(w, r, err, "patient")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"changes": nonNil(changes)})
}

// wardParam reads the ward in the path. A name no ward can have is 404, like
// an unknown ward.
func wardParam(w http.ResponseWriter, r *http.Request) (string, bool) {
	ward := r.PathValue("ward")
	if ward == "" || len(ward) > 128 || strings.ContainsFunc(ward, unprintable) {
		writeError(w, http.StatusNotFound, "not_found", "ward not found")
		return "", false
	}
	return ward, true
}

func (h *handlers) wardThresholds(w http.ResponseWriter, r *http.Request) {
	ward, ok := wardParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	ts, err := h.store.wardThresholds(ctx, ward)
	if err != nil {
		h.fail(w, r, err, "ward")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"thresholds": nonNil(ts)})
}

func (h *handlers) setWardThreshold(w http.ResponseWriter, r *http.Request) {
	ward, ok := wardParam(w, r)
	if !ok {
		return
	}
	metric, severity, ok := ruleParams(w, r)
	if !ok {
		return
	}
	e, err := parseEdit(r.Body, metric)
	if err != nil {
		h.countEdit("ward_set", err)
		writeError(w, http.StatusBadRequest, "invalid_threshold", err.Error())
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	t, err := h.store.setWardDefault(ctx, ward, metric, severity, e.MinValue, e.MaxValue, e.expect, principalFrom(r.Context()))
	h.countEdit("ward_set", err)
	if err != nil {
		h.fail(w, r, err, "ward with patients")
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (h *handlers) resetWardThreshold(w http.ResponseWriter, r *http.Request) {
	ward, ok := wardParam(w, r)
	if !ok {
		return
	}
	metric, severity, ok := ruleParams(w, r)
	if !ok {
		return
	}
	expect, err := parseExpectation(r.URL.Query())
	if err != nil {
		h.countEdit("ward_reset", err)
		writeError(w, http.StatusBadRequest, "invalid_threshold", err.Error())
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	t, err := h.store.resetWardDefault(ctx, ward, metric, severity, expect, principalFrom(r.Context()))
	h.countEdit("ward_reset", err)
	if err != nil {
		h.fail(w, r, err, "ward or its rule")
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (h *handlers) wardThresholdChanges(w http.ResponseWriter, r *http.Request) {
	ward, ok := wardParam(w, r)
	if !ok {
		return
	}
	limit, ok := listLimit(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	changes, err := h.store.wardThresholdChanges(ctx, ward, limit)
	if err != nil {
		h.fail(w, r, err, "ward")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"changes": nonNil(changes)})
}

func (h *handlers) history(w http.ResponseWriter, r *http.Request) {
	from, to, bucket, upToNow, msg := historyParams(r.URL.Query().Get, h.now(), h.maxSkew)
	if msg != "" {
		writeError(w, http.StatusBadRequest, "invalid_range", msg)
		return
	}
	id, ok := patientParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	// Up to now, the reply is what the server had received by then; see historyQuery.
	points, err := h.store.history(ctx, id, from, to, bucket, upToNow, h.maxSkew)
	if err != nil {
		h.fail(w, r, err, "patient")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"from": from, "to": to, "bucket_seconds": int64(bucket / time.Second), "points": nonNil(points),
	})
}

// historyParams reads from and to (RFC 3339; by default the hour up to now)
// and bucket (a duration such as 1m; by default the narrowest of
// historyBuckets that keeps the response within maxHistoryPoints). upToNow
// reports that to was left out: the reply then also covers frames sent up to
// maxSkew past it (see historyQuery), which the bucket limit counts. It
// returns a message for the client if they're invalid.
func historyParams(get func(string) string, now time.Time, maxSkew time.Duration) (from, to time.Time, bucket time.Duration, upToNow bool, msg string) {
	from, to, upToNow, msg = rangeParams(get, now)
	if msg != "" {
		return from, to, 0, false, msg
	}
	span := to.Sub(from)
	var err error
	// The buckets the reply can have: past now too, up to now.
	if upToNow {
		span += maxSkew
	}
	if v := get("bucket"); v != "" {
		if bucket, err = time.ParseDuration(v); err != nil || bucket < time.Second || bucket%time.Second != 0 {
			return from, to, 0, false, "bucket must be a whole number of seconds, at least 1s, such as 1m"
		}
		if bucketsIn(span, bucket) > maxHistoryPoints {
			return from, to, 0, false, "bucket is too narrow for the range: at most " + strconv.Itoa(maxHistoryPoints) + " buckets"
		}
		return from.UTC(), to.UTC(), bucket, upToNow, ""
	}
	bucket = historyBuckets[len(historyBuckets)-1]
	for _, b := range historyBuckets {
		if bucketsIn(span, b) <= maxHistoryPoints {
			bucket = b
			break
		}
	}
	return from.UTC(), to.UTC(), bucket, upToNow, ""
}

// rangeParams reads from and to (RFC 3339; by default the hour up to now, or
// the hour before to), which must be at most maxHistoryRange apart. upToNow
// reports that to was left out. It returns a message for the client if
// they're invalid.
func rangeParams(get func(string) string, now time.Time) (from, to time.Time, upToNow bool, msg string) {
	to, from, upToNow = now, now.Add(-time.Hour), true
	var err error
	if v := get("to"); v != "" {
		upToNow = false
		if to, err = time.Parse(time.RFC3339, v); err != nil {
			return from, to, false, "to must be an RFC 3339 time such as 2026-11-07T12:00:00Z"
		}
		if get("from") == "" {
			from = to.Add(-time.Hour)
		}
	}
	if v := get("from"); v != "" {
		if from, err = time.Parse(time.RFC3339, v); err != nil {
			return from, to, false, "from must be an RFC 3339 time such as 2026-11-07T11:00:00Z"
		}
	}
	if span := to.Sub(from); span <= 0 || span > maxHistoryRange {
		return from, to, false, "from must be before to, and at most 31 days before it"
	}
	return from, to, upToNow, ""
}

// bucketsIn is how many buckets of width b cover span, counting a partial
// last one. Buckets start at from, so there are no others.
func bucketsIn(span, b time.Duration) int64 {
	return int64((span + b - 1) / b)
}

func (h *handlers) alerts(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	from, to, _, msg := rangeParams(q.Get, h.now())
	if msg != "" {
		writeError(w, http.StatusBadRequest, "invalid_range", msg)
		return
	}
	limit, ok := listLimit(w, r)
	if !ok {
		return
	}
	// pgx sends times to the microsecond, so compare cursors with the range
	// as the query will see it.
	from, to = from.UTC().Truncate(time.Microsecond), to.UTC().Truncate(time.Microsecond)
	// A next always falls within the range of the request that returned it;
	// one that doesn't was made up, and may not even be a time Postgres
	// can hold.
	before, ok := parseAlertCursor(q.Get("before"))
	if !ok || before != nil && (before.detectedAt.Before(from) || before.detectedAt.After(to)) {
		writeError(w, http.StatusBadRequest, "invalid_cursor", "before must be a next value from an earlier page with the same from and to")
		return
	}
	id, ok := patientParam(w, r)
	if !ok {
		return
	}
	ctx, cancel := queryCtx(r)
	defer cancel()
	// One more than the page, to tell whether there's another.
	alerts, err := h.store.alerts(ctx, id, from, to, before, limit+1)
	if err != nil {
		h.fail(w, r, err, "patient")
		return
	}
	var next *string
	if len(alerts) > limit {
		alerts = alerts[:limit]
		last := alerts[limit-1]
		c := alertCursor{detectedAt: last.DetectedAt, alertID: last.AlertID}.String()
		next = &c
	}
	writeJSON(w, http.StatusOK, map[string]any{"from": from, "to": to, "alerts": nonNil(alerts), "next": next})
}

// nonNil makes an empty result encode as [] rather than null.
func nonNil[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}
