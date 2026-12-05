package persist

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

// reasonRejectedByDatabase labels persist_records_invalid_total, along with
// telemetry's decoding and validation reasons.
const reasonRejectedByDatabase = "rejected_by_database"

// retention matches the telemetry and alerts hypertables' retention policies
// (migrations 000002 and 000009). A frame ingested, or an alert's frame sent,
// longer ago would be dropped at once, and accepting one would let a single
// record create a chunk arbitrarily far in the past.
const retention = 30 * 24 * time.Hour

// batch holds frames as columns, one slice per telemetry column, for a
// single multi-row insert. maxSkew is how far a frame's sent_at may be from
// its ingested_at.
type batch struct {
	maxSkew               time.Duration
	sentAt, ingestedAt    []time.Time
	deviceID, patientID   []string
	seq                   []int64
	heartRate, spo2, temp []*float64
}

func (b *batch) len() int { return len(b.seq) }

// row returns a batch holding only row i.
func (b *batch) row(i int) *batch {
	return &batch{
		maxSkew: b.maxSkew,
		sentAt:  b.sentAt[i : i+1], ingestedAt: b.ingestedAt[i : i+1],
		deviceID: b.deviceID[i : i+1], patientID: b.patientID[i : i+1],
		seq: b.seq[i : i+1], heartRate: b.heartRate[i : i+1], spo2: b.spo2[i : i+1], temp: b.temp[i : i+1],
	}
}

// add decodes and validates one record (telemetry.Decode) and appends it, or
// returns why it can't be stored. A record the database would reject on every
// attempt would otherwise stop the consumer. ingested_at must fall within the
// retention period, which bounds the chunks one record can create.
func (b *batch) add(value []byte, now time.Time) string {
	f, reason := telemetry.Decode(value, now, b.maxSkew, retention)
	if reason != "" {
		return reason
	}
	b.sentAt = append(b.sentAt, f.GetSentAt().AsTime())
	b.ingestedAt = append(b.ingestedAt, f.GetIngestedAt().AsTime())
	b.deviceID = append(b.deviceID, f.GetDeviceId())
	b.patientID = append(b.patientID, f.GetPatientId())
	b.seq = append(b.seq, int64(f.GetSeq()))
	b.heartRate = append(b.heartRate, f.HeartRateBpm)
	b.spo2 = append(b.spo2, f.Spo2Percent)
	b.temp = append(b.temp, f.TemperatureCelsius)
	return ""
}

// insertSQL writes a whole batch in one statement. Frames already stored
// (same device_id, seq and sent_at, e.g. redelivered after a restart) are
// skipped, so writes are idempotent. timestamptz keeps microseconds, so two
// frames from one device with the same seq and sent_at within the same
// microsecond count as one; a device increments seq on every frame, so only
// a resend can do that.
const insertSQL = `INSERT INTO telemetry
    (sent_at, ingested_at, device_id, patient_id, seq, heart_rate_bpm, spo2_percent, temperature_celsius)
SELECT * FROM unnest($1::timestamptz[], $2::timestamptz[], $3::text[], $4::text[], $5::bigint[],
                     $6::float8[], $7::float8[], $8::float8[])
ON CONFLICT (device_id, seq, sent_at) DO NOTHING`

// insertFunc writes a batch and returns how many rows were new.
type insertFunc[R any] func(ctx context.Context, b R) (int64, error)

// insertWith returns an insertFunc that writes frames to pool.
func insertWith(pool *pgxpool.Pool) insertFunc[*batch] {
	return func(ctx context.Context, b *batch) (int64, error) {
		tag, err := pool.Exec(ctx, insertSQL,
			b.sentAt, b.ingestedAt, b.deviceID, b.patientID, b.seq, b.heartRate, b.spo2, b.temp)
		if err != nil {
			return 0, err
		}
		return tag.RowsAffected(), nil
	}
}

// isDataError reports whether the database rejected the data itself, so
// retrying the same rows can never succeed: SQLSTATE class 22 (data
// exception, e.g. an invalid byte sequence), 23 (integrity constraint
// violation) or 54 (program limit exceeded, e.g. an index row too large).
// Anything else (a lost connection, a timeout, the database starting up or
// out of resources, a permissions mistake) may pass on a retry.
func isDataError(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || len(pgErr.Code) < 2 {
		return false
	}
	switch pgErr.Code[:2] {
	case "22", "23", "54":
		return true
	}
	return false
}
