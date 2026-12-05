package persist

import (
	"context"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

// Reasons a record on the alerts topic is skipped, besides
// reasonRejectedByDatabase. They label persist_alert_records_invalid_total.
const (
	reasonAlertMalformed  = "malformed"
	reasonAlertSignature  = "bad_signature"
	reasonAlertID         = "invalid_alert_id"
	reasonAlertPatientID  = "invalid_patient_id"
	reasonAlertRule       = "invalid_rule"
	reasonAlertValue      = "invalid_value"
	reasonAlertSentAt     = "sent_at_out_of_range"
	reasonAlertDetectedAt = "detected_at_out_of_range"
)

// maxAlertWindow bounds an alert's evaluation window; the workers' are
// seconds to minutes long.
const maxAlertWindow = 24 * time.Hour

// alertIDPattern is the workers' alert IDs: 16 bytes of HMAC, in hex.
var alertIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// alertBatch holds alerts as columns, one slice per alerts column, for a
// single multi-row insert. maxSkew is how far ahead of the server's clock an
// alert's times may be. With a key, only alerts it verifies are stored;
// without one, alerts aren't verified.
type alertBatch struct {
	maxSkew            time.Duration
	key                alertsig.Key
	alertID, patientID []string
	metric, severity   []string
	value, threshold   []float64
	windowSeconds      []int32
	sentAt, detectedAt []time.Time
}

func (b *alertBatch) len() int { return len(b.alertID) }

// row returns a batch holding only row i.
func (b *alertBatch) row(i int) *alertBatch {
	return &alertBatch{
		maxSkew: b.maxSkew, key: b.key,
		alertID: b.alertID[i : i+1], patientID: b.patientID[i : i+1],
		metric: b.metric[i : i+1], severity: b.severity[i : i+1],
		value: b.value[i : i+1], threshold: b.threshold[i : i+1], windowSeconds: b.windowSeconds[i : i+1],
		sentAt: b.sentAt[i : i+1], detectedAt: b.detectedAt[i : i+1],
	}
}

// add decodes and validates one record and appends it, or returns why it
// can't be stored. Anything that can produce to the topic is checked, not
// only the workers: the alert must carry the workers' signature, and even a
// signed one must be valid. sent_at must fall within the retention period,
// which bounds the chunks one record can create, neither time may be more
// than maxSkew ahead of now, and detected_at no more than 2*maxSkew before
// sent_at.
func (b *alertBatch) add(value []byte, now time.Time) string {
	var a pulsesyncv1.Alert
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &a); err != nil {
		return reasonAlertMalformed
	}
	if b.key != nil && !b.key.Verify(&a) {
		return reasonAlertSignature
	}
	switch {
	case !alertIDPattern.MatchString(a.GetAlertId()):
		return reasonAlertID
	case !telemetry.ValidID(a.GetPatientId()):
		return reasonAlertPatientID
	}
	metric, severity, window, ok := alertRule(&a)
	if !ok {
		return reasonAlertRule
	}
	if !finite(a.GetValue()) || !finite(a.GetThreshold()) {
		return reasonAlertValue
	}
	sentAt, ok := within(a.GetHops().GetSentAt(), now.Add(-retention), now.Add(b.maxSkew))
	if !ok {
		return reasonAlertSentAt
	}
	// The workers detect an alert after its frame arrives, which may be up
	// to maxSkew before the device's clock says it was sent, as ingest's
	// clock says it arrived; the second maxSkew allows for the workers' clock
	// being behind ingest's.
	earliest := sentAt.Add(-2 * b.maxSkew)
	if oldest := now.Add(-retention); earliest.Before(oldest) {
		earliest = oldest
	}
	detectedAt, ok := within(a.GetHops().GetDetectedAt(), earliest, now.Add(b.maxSkew))
	if !ok {
		return reasonAlertDetectedAt
	}
	b.alertID = append(b.alertID, a.GetAlertId())
	b.patientID = append(b.patientID, a.GetPatientId())
	b.metric = append(b.metric, metric)
	b.severity = append(b.severity, severity)
	b.value = append(b.value, a.GetValue())
	b.threshold = append(b.threshold, a.GetThreshold())
	b.windowSeconds = append(b.windowSeconds, window)
	b.sentAt = append(b.sentAt, sentAt)
	b.detectedAt = append(b.detectedAt, detectedAt)
	return ""
}

// alertRule returns a's metric and severity as the database names them, and
// its window in whole seconds (0 for an instant rule), or ok=false if any is
// one the workers don't raise.
func alertRule(a *pulsesyncv1.Alert) (metric, severity string, window int32, ok bool) {
	switch a.GetMetric() {
	case pulsesyncv1.Metric_METRIC_HEART_RATE, pulsesyncv1.Metric_METRIC_SPO2, pulsesyncv1.Metric_METRIC_TEMPERATURE,
		pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION:
	default:
		return "", "", 0, false
	}
	switch a.GetSeverity() {
	case pulsesyncv1.Severity_SEVERITY_WARNING, pulsesyncv1.Severity_SEVERITY_CRITICAL:
	default:
		return "", "", 0, false
	}
	if w := a.GetWindow(); w != nil {
		if w.CheckValid() != nil {
			return "", "", 0, false
		}
		d := w.AsDuration()
		if d < 0 || d > maxAlertWindow || d%time.Second != 0 {
			return "", "", 0, false
		}
		window = int32(d / time.Second)
	}
	return strings.TrimPrefix(a.GetMetric().String(), "METRIC_"), strings.TrimPrefix(a.GetSeverity().String(), "SEVERITY_"), window, true
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

// within returns t, or ok=false if it's unset or outside [from, to].
func within(t *timestamppb.Timestamp, from, to time.Time) (time.Time, bool) {
	if t.CheckValid() != nil {
		return time.Time{}, false
	}
	at := t.AsTime()
	return at, !at.Before(from) && !at.After(to)
}

// insertAlertsSQL writes a whole batch in one statement. Alerts already
// stored (same alert_id and sent_at, e.g. redelivered after a restart, or
// republished by a retried detection) are skipped, so writes are idempotent.
const insertAlertsSQL = `INSERT INTO alerts
    (alert_id, patient_id, metric, severity, value, threshold, window_seconds, sent_at, detected_at)
SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::float8[], $6::float8[],
                     $7::integer[], $8::timestamptz[], $9::timestamptz[])
ON CONFLICT (alert_id, sent_at) DO NOTHING`

// insertAlertsWith returns an insertFunc that writes alerts to pool.
func insertAlertsWith(pool *pgxpool.Pool) insertFunc[*alertBatch] {
	return func(ctx context.Context, b *alertBatch) (int64, error) {
		tag, err := pool.Exec(ctx, insertAlertsSQL,
			b.alertID, b.patientID, b.metric, b.severity, b.value, b.threshold, b.windowSeconds, b.sentAt, b.detectedAt)
		if err != nil {
			return 0, err
		}
		return tag.RowsAffected(), nil
	}
}
