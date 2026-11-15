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

func (s *store) wards(ctx context.Context) ([]Ward, error) {
	rows, err := s.pool.Query(ctx, `SELECT ward, count(*) FROM patients WHERE ward IS NOT NULL GROUP BY ward ORDER BY ward`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Ward, error) {
		var w Ward
		return w, r.Scan(&w.Name, &w.Patients)
	})
}

const patientColumns = `p.id, p.display_name, p.ward,
	coalesce((SELECT array_agg(d.id ORDER BY d.id) FROM devices d WHERE d.patient_id = p.id), '{}')`

func scanPatient(r pgx.CollectableRow) (Patient, error) {
	var p Patient
	return p, r.Scan(&p.ID, &p.DisplayName, &p.Ward, &p.DeviceIDs)
}

// patients lists patients, in ward if it isn't empty.
func (s *store) patients(ctx context.Context, ward string) ([]Patient, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+patientColumns+` FROM patients p
		WHERE $1 = '' OR p.ward = $1 ORDER BY p.id`, ward)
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
		FROM thresholds WHERE patient_id IS NULL ORDER BY metric, severity, window_seconds`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanThreshold)
}

// effectiveThresholds returns the rules in force for a patient, as the stream
// workers merge them: each default, unless the patient has a rule with the
// same metric, severity and window, plus the patient's other rules.
func (s *store) effectiveThresholds(ctx context.Context, patientID string) ([]Threshold, error) {
	if _, err := s.patient(ctx, patientID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT metric, severity,
			CASE WHEN o.id IS NULL THEN d.min_value ELSE o.min_value END,
			CASE WHEN o.id IS NULL THEN d.max_value ELSE o.max_value END,
			window_seconds,
			CASE WHEN o.id IS NULL THEN 'default' ELSE 'override' END,
			coalesce(o.updated_at, d.updated_at)
		FROM (SELECT * FROM thresholds WHERE patient_id IS NULL) d
		FULL JOIN (SELECT * FROM thresholds WHERE patient_id = $1) o USING (metric, severity, window_seconds)
		ORDER BY metric, severity, window_seconds`, patientID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanThreshold)
}

// setOverride sets a patient's own bounds for the default rule with metric
// and severity (database names), keeping its window, records the change and
// notifies the workers, in one transaction. It returns the rule now in force.
func (s *store) setOverride(ctx context.Context, patientID, metric, severity string, minV, maxV *float64, by principal) (Threshold, error) {
	var out Threshold
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		def, err := lockForEdit(ctx, tx, patientID, metric, severity)
		if err != nil {
			return err
		}
		oldMin, oldMax := def.min, def.max
		var cur bounds
		err = tx.QueryRow(ctx, `SELECT min_value, max_value FROM thresholds
			WHERE patient_id = $1 AND metric = $2 AND severity = $3 AND window_seconds = $4`,
			patientID, metric, severity, def.window).Scan(&cur.min, &cur.max)
		switch {
		case err == nil:
			oldMin, oldMax = cur.min, cur.max
		case !errors.Is(err, pgx.ErrNoRows):
			return err
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO thresholds (patient_id, metric, severity, min_value, max_value, window_seconds)
			VALUES ($1, $2, $3, $4, $5, $6)
			ON CONFLICT (patient_id, metric, severity, window_seconds)
			DO UPDATE SET min_value = EXCLUDED.min_value, max_value = EXCLUDED.max_value, updated_at = now()
			RETURNING updated_at`,
			patientID, metric, severity, minV, maxV, def.window).Scan(&out.UpdatedAt); err != nil {
			return err
		}
		out = Threshold{
			Metric: apiMetric(metric), Severity: apiSeverity(severity), MinValue: minV, MaxValue: maxV,
			WindowSeconds: def.window, Source: "override", UpdatedAt: out.UpdatedAt,
		}
		return audit(ctx, tx, patientID, metric, severity, def.window, "set", bounds{oldMin, oldMax}, bounds{minV, maxV}, by)
	})
	return out, err
}

// resetOverride removes a patient's override of the default rule with metric
// and severity, records the change and notifies the workers. It returns the
// default, now in force, or errNotFound if there was no override.
func (s *store) resetOverride(ctx context.Context, patientID, metric, severity string, by principal) (Threshold, error) {
	var out Threshold
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		def, err := lockForEdit(ctx, tx, patientID, metric, severity)
		if err != nil {
			return err
		}
		var cur bounds
		err = tx.QueryRow(ctx, `DELETE FROM thresholds
			WHERE patient_id = $1 AND metric = $2 AND severity = $3 AND window_seconds = $4
			RETURNING min_value, max_value`, patientID, metric, severity, def.window).Scan(&cur.min, &cur.max)
		if errors.Is(err, pgx.ErrNoRows) {
			return errNotFound
		} else if err != nil {
			return err
		}
		out = Threshold{
			Metric: apiMetric(metric), Severity: apiSeverity(severity), MinValue: def.min, MaxValue: def.max,
			WindowSeconds: def.window, Source: "default", UpdatedAt: def.updatedAt,
		}
		return audit(ctx, tx, patientID, metric, severity, def.window, "reset", cur, bounds{def.min, def.max}, by)
	})
	return out, err
}

type bounds struct{ min, max *float64 }

type defaultRule struct {
	bounds
	window    int32
	updatedAt time.Time
}

// lockForEdit locks the patient's row, so edits of one patient's thresholds
// are serialised and audited in order, and returns the default rule an
// override of metric and severity replaces.
func lockForEdit(ctx context.Context, tx pgx.Tx, patientID, metric, severity string) (defaultRule, error) {
	var one int
	// NO KEY UPDATE serialises edits without blocking foreign-key checks
	// against the row, such as a device being assigned to the patient.
	err := tx.QueryRow(ctx, `SELECT 1 FROM patients WHERE id = $1 FOR NO KEY UPDATE`, patientID).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return defaultRule{}, errNotFound
	} else if err != nil {
		return defaultRule{}, err
	}
	rows, err := tx.Query(ctx, `SELECT min_value, max_value, window_seconds, updated_at FROM thresholds
		WHERE patient_id IS NULL AND metric = $1 AND severity = $2`, metric, severity)
	if err != nil {
		return defaultRule{}, err
	}
	def, err := pgx.CollectExactlyOneRow(rows, func(r pgx.CollectableRow) (defaultRule, error) {
		var d defaultRule
		return d, r.Scan(&d.min, &d.max, &d.window, &d.updatedAt)
	})
	if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, pgx.ErrTooManyRows) {
		return defaultRule{}, errNoDefault
	}
	return def, err
}

func audit(ctx context.Context, tx pgx.Tx, patientID, metric, severity string, window int32, action string, old, cur bounds, by principal) error {
	if _, err := tx.Exec(ctx, `INSERT INTO threshold_changes
		(patient_id, metric, severity, window_seconds, action, old_min, old_max, new_min, new_max, changed_by, changed_by_email, changed_by_role)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)`,
		patientID, metric, severity, window, action, old.min, old.max, cur.min, cur.max, by.uid, by.email, string(by.role)); err != nil {
		return err
	}
	// Delivered only if the transaction commits.
	_, err := tx.Exec(ctx, `SELECT pg_notify($1, '')`, thresholdsChannel)
	return err
}

func (s *store) thresholdChanges(ctx context.Context, patientID string, limit int) ([]ThresholdChange, error) {
	if _, err := s.patient(ctx, patientID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT metric, severity, window_seconds, action, old_min, old_max, new_min, new_max, changed_by, changed_by_email, changed_by_role, changed_at
		FROM threshold_changes WHERE patient_id = $1 ORDER BY changed_at DESC, id DESC LIMIT $2`, patientID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (ThresholdChange, error) {
		var c ThresholdChange
		var metric, severity string
		err := r.Scan(&metric, &severity, &c.WindowSeconds, &c.Action, &c.OldMin, &c.OldMax, &c.NewMin, &c.NewMax, &c.ChangedBy, &c.ChangedByEmail, &c.ChangedByRole, &c.ChangedAt)
		c.Metric, c.Severity = apiMetric(metric), apiSeverity(severity)
		return c, err
	})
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
