package api

import (
	"context"
	"encoding/base64"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// AlertRecord is one alert in a patient's history (#39), as the persist
// service stored it from the alerts topic. SentAt is the triggering frame's
// (for a device-connection alert, the device's last frame before it went
// silent), and DetectedAt when the workers raised the alert.
type AlertRecord struct {
	AlertID       string    `json:"alert_id"`
	Metric        string    `json:"metric"`
	Severity      string    `json:"severity"`
	Value         float64   `json:"value"`
	Threshold     float64   `json:"threshold"`
	WindowSeconds int32     `json:"window_seconds"`
	SentAt        time.Time `json:"sent_at"`
	DetectedAt    time.Time `json:"detected_at"`
}

// alertCursor is where a page of alerts ended: its last alert's detected_at
// and ID. The next page has the alerts before it in the order
// (detected_at, alert_id), so alerts stored meanwhile don't shift it.
type alertCursor struct {
	detectedAt time.Time
	alertID    string
}

// String encodes c for a reply's next: the microseconds of detected_at (all
// the database keeps) and the ID, base64url-encoded so clients treat it as
// opaque.
func (c alertCursor) String() string {
	return base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(c.detectedAt.UnixMicro(), 10) + "." + c.alertID))
}

// parseAlertCursor decodes a request's before, which must be a String from
// an earlier reply. ok is false if it isn't; c is nil if v is empty.
func parseAlertCursor(v string) (c *alertCursor, ok bool) {
	if v == "" {
		return nil, true
	}
	b, err := base64.RawURLEncoding.DecodeString(v)
	if err != nil {
		return nil, false
	}
	micros, id, found := strings.Cut(string(b), ".")
	if !found || !alertIDPattern.MatchString(id) {
		return nil, false
	}
	us, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return nil, false
	}
	return &alertCursor{detectedAt: time.UnixMicro(us).UTC(), alertID: id}, true
}

// alertsQuery is alerts' query, with parameters patient ($1), from ($2), the
// page's end ($3 and $4: detected_at and alert_id) and limit ($5). It reads
// alerts_patient_detected_idx in order; detected_at <= $3 lets the index
// bound the scan, which the row comparison alone may not.
const alertsQuery = `
	SELECT alert_id, metric, severity, value, threshold, window_seconds, sent_at, detected_at
	FROM alerts
	WHERE patient_id = $1 AND detected_at >= $2 AND detected_at <= $3 AND (detected_at, alert_id) < ($3, $4)
	ORDER BY detected_at DESC, alert_id DESC
	LIMIT $5`

// alerts returns up to limit of a patient's alerts detected in [from, to),
// newest first, and with before, only those before it. It returns errNotFound
// for an unknown patient.
func (s *store) alerts(ctx context.Context, patientID string, from, to time.Time, before *alertCursor, limit int) ([]AlertRecord, error) {
	if _, err := s.patient(ctx, patientID); err != nil {
		return nil, err
	}
	// to with the lowest ID is the same bound as detected_at < to.
	end := alertCursor{detectedAt: to}
	if before != nil && before.detectedAt.Before(to) {
		end = *before
	}
	rows, err := s.pool.Query(ctx, alertsQuery, patientID, from, end.detectedAt, end.alertID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (AlertRecord, error) {
		var a AlertRecord
		if err := r.Scan(&a.AlertID, &a.Metric, &a.Severity, &a.Value, &a.Threshold, &a.WindowSeconds, &a.SentAt, &a.DetectedAt); err != nil {
			return AlertRecord{}, err
		}
		a.Metric, a.Severity = apiMetric(a.Metric), apiSeverity(a.Severity)
		a.SentAt, a.DetectedAt = a.SentAt.UTC(), a.DetectedAt.UTC()
		return a, nil
	})
}
