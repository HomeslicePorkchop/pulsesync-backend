package persist

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

// Reasons a record is skipped, besides telemetry's validation reasons. They
// label persist_records_invalid_total.
const (
	reasonMalformed          = "malformed"
	reasonMissingIngestedAt  = "missing_ingested_at"
	reasonIngestedAtOutRange = "ingested_at_out_of_range"
	reasonRejectedByDatabase = "rejected_by_database"
)

// retention matches the telemetry hypertable's retention policy (migration
// 000002). A frame ingested longer ago would be dropped at once, and accepting
// one would let a single record create a chunk arbitrarily far in the past.
const retention = 30 * 24 * time.Hour

// batch holds frames as columns, one slice per telemetry column, for a
// single multi-row insert.
type batch struct {
	sentAt, ingestedAt    []time.Time
	deviceID, patientID   []string
	seq                   []int64
	heartRate, spo2, temp []*float64
}

func (b *batch) len() int { return len(b.seq) }

// row returns a batch holding only row i.
func (b *batch) row(i int) *batch {
	return &batch{
		sentAt: b.sentAt[i : i+1], ingestedAt: b.ingestedAt[i : i+1],
		deviceID: b.deviceID[i : i+1], patientID: b.patientID[i : i+1],
		seq: b.seq[i : i+1], heartRate: b.heartRate[i : i+1], spo2: b.spo2[i : i+1], temp: b.temp[i : i+1],
	}
}

// add decodes and validates one record and appends it, or returns why it
// can't be stored. Anything that can produce to the topic is checked here,
// not only ingest: a record the database would reject on every attempt would
// otherwise stop the consumer. Frames get ingest's checks (internal/telemetry),
// with sent_at judged against the frame's ingested_at rather than now, since
// a backlog can be stored days later. ingested_at itself must fall within the
// retention period and not be in the future, which bounds the chunks one
// record can create.
func (b *batch) add(value []byte, now time.Time, maxSkew time.Duration) string {
	var f pulsesyncv1.TelemetryFrame
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &f); err != nil {
		return reasonMalformed
	}
	if f.GetIngestedAt().CheckValid() != nil {
		return reasonMissingIngestedAt
	}
	ingestedAt := f.GetIngestedAt().AsTime()
	if ingestedAt.After(now.Add(maxSkew)) || ingestedAt.Before(now.Add(-retention)) {
		return reasonIngestedAtOutRange
	}
	if reason := telemetry.Validate(&f, ingestedAt, maxSkew); reason != "" {
		return reason
	}
	b.sentAt = append(b.sentAt, f.GetSentAt().AsTime())
	b.ingestedAt = append(b.ingestedAt, ingestedAt)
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
type insertFunc func(ctx context.Context, b *batch) (int64, error)

// insertWith returns an insertFunc that writes to pool.
func insertWith(pool *pgxpool.Pool) insertFunc {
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
