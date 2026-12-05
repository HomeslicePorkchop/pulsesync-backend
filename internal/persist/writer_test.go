package persist

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

var testTime = time.Date(2026, 11, 2, 12, 0, 0, 123456789, time.UTC)

const testSkew = 5 * time.Minute

func frame() *pulsesyncv1.TelemetryFrame {
	return &pulsesyncv1.TelemetryFrame{
		DeviceId:     "sim-dev-00001",
		PatientId:    "sim-pat-00001",
		Seq:          4294967295,
		HeartRateBpm: proto.Float64(72),
		SentAt:       timestamppb.New(testTime),
		IngestedAt:   timestamppb.New(testTime.Add(time.Millisecond)),
	}
}

func marshal(t *testing.T, f *pulsesyncv1.TelemetryFrame) []byte {
	t.Helper()
	b, err := proto.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func with(modify func(*pulsesyncv1.TelemetryFrame)) *pulsesyncv1.TelemetryFrame {
	f := frame()
	modify(f)
	return f
}

func TestBatchAddKeepsEveryColumn(t *testing.T) {
	b := batch{maxSkew: testSkew}
	if reason := b.add(marshal(t, frame()), testTime); reason != "" {
		t.Fatalf("a valid frame was rejected: %s", reason)
	}
	if b.len() != 1 || b.deviceID[0] != "sim-dev-00001" || b.patientID[0] != "sim-pat-00001" ||
		b.seq[0] != 4294967295 || !b.sentAt[0].Equal(testTime) || !b.ingestedAt[0].Equal(testTime.Add(time.Millisecond)) {
		t.Errorf("columns don't match the frame: %+v", b)
	}
	// A missing reading must stay NULL, not become 0.
	if b.heartRate[0] == nil || *b.heartRate[0] != 72 || b.spo2[0] != nil || b.temp[0] != nil {
		t.Errorf("vitals = %v, %v, %v; want 72, NULL, NULL", b.heartRate[0], b.spo2[0], b.temp[0])
	}
}

func TestBatchAddAcceptsABacklog(t *testing.T) {
	// Stored a week after it arrived: sent_at is judged against ingested_at.
	b := batch{maxSkew: testSkew}
	if reason := b.add(marshal(t, frame()), testTime.Add(7*24*time.Hour)); reason != "" {
		t.Errorf("a week-old frame was rejected: %s", reason)
	}
}

func TestBatchAddRejectsUnstorableRecords(t *testing.T) {
	tests := map[string]struct {
		value []byte
		want  string
	}{
		"not protobuf":   {[]byte{0xff, 0xff, 0xff}, telemetry.ReasonMalformed},
		"no ingested_at": {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) { f.IngestedAt = nil })), telemetry.ReasonMissingIngestedAt},
		"ingested in the future": {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) {
			f.IngestedAt = timestamppb.New(testTime.Add(time.Hour))
			f.SentAt = f.IngestedAt
		})), telemetry.ReasonIngestedAtOutRange},
		"ingested before retention": {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) {
			f.IngestedAt = timestamppb.New(testTime.Add(-31 * 24 * time.Hour))
			f.SentAt = f.IngestedAt
		})), telemetry.ReasonIngestedAtOutRange},
		"sent_at far from ingested_at": {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) {
			f.SentAt = timestamppb.New(time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC))
		})), telemetry.ReasonSentAtSkew},
		"no device":     {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = "" })), telemetry.ReasonDeviceID},
		"NUL in device": {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = "dev\x00" })), telemetry.ReasonDeviceID},
		"huge patient":  {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) { f.PatientId = strings.Repeat("p", 3000) })), telemetry.ReasonPatientID},
		"NaN vital":     {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) { f.HeartRateBpm = proto.Float64(math.NaN()) })), telemetry.ReasonHeartRate},
		"no sent_at":    {marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) { f.SentAt = nil })), telemetry.ReasonMissingSentAt},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := batch{maxSkew: testSkew}
			if got := b.add(tt.value, testTime); got != tt.want || b.len() != 0 {
				t.Errorf("add() = %q with %d rows, want %q and none", got, b.len(), tt.want)
			}
		})
	}
}

func TestIsDataError(t *testing.T) {
	for code, want := range map[string]bool{
		"22021": true,  // invalid byte sequence
		"23505": true,  // unique violation
		"54000": true,  // index row too large
		"08006": false, // connection failure
		"57P03": false, // database starting up
		"53200": false, // out of memory
		"42501": false, // insufficient privilege: an operator can fix it
	} {
		if got := isDataError(&pgconn.PgError{Code: code}); got != want {
			t.Errorf("isDataError(%s) = %v, want %v", code, got, want)
		}
	}
	if isDataError(errors.New("connection refused")) || isDataError(context.DeadlineExceeded) {
		t.Error("errors from outside the database aren't data errors")
	}
}

// newTestConsumer returns a consumer whose inserts go to insert.
func newTestConsumer(insert insertFunc[*batch]) *consumer[*batch] {
	return &consumer[*batch]{insert: insert, now: func() time.Time { return testTime }, m: newMetrics().telemetry, log: slog.New(slog.DiscardHandler)}
}

func threeFrames(t *testing.T) *batch {
	t.Helper()
	b := batch{maxSkew: testSkew}
	for _, d := range []string{"dev-a", "dev-bad", "dev-c"} {
		if reason := b.add(marshal(t, with(func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = d })), testTime); reason != "" {
			t.Fatal(reason)
		}
	}
	return &b
}

func TestStoreSkipsOnlyTheRowsTheDatabaseRejects(t *testing.T) {
	var stored []string
	c := newTestConsumer(func(_ context.Context, b *batch) (int64, error) {
		for _, d := range b.deviceID {
			if d == "dev-bad" {
				return 0, &pgconn.PgError{Code: "54000"} // fails every time it's included
			}
		}
		stored = append(stored, b.deviceID...)
		return int64(b.len()), nil
	})
	if !c.store(t.Context(), threeFrames(t)) {
		t.Fatal("store() = false, want the batch handled")
	}
	if strings.Join(stored, ",") != "dev-a,dev-c" {
		t.Errorf("stored %v, want the two good frames", stored)
	}
	if testutil.ToFloat64(c.m.invalid.WithLabelValues(reasonRejectedByDatabase)) != 1 || testutil.ToFloat64(c.m.inserted) != 2 {
		t.Error("want 1 rejected and 2 inserted")
	}
}

func TestStoreRetriesTransientErrors(t *testing.T) {
	calls := 0
	c := newTestConsumer(func(_ context.Context, b *batch) (int64, error) {
		calls++
		if calls < 3 {
			return 0, &pgconn.PgError{Code: "08006"} // connection lost
		}
		return int64(b.len()), nil
	})
	if !c.store(t.Context(), threeFrames(t)) || calls != 3 {
		t.Errorf("store() after %d calls, want success on the third", calls)
	}
	if testutil.ToFloat64(c.m.insertErrors) != 2 || testutil.ToFloat64(c.m.inserted) != 3 {
		t.Error("want 2 retried errors and all 3 frames inserted")
	}
}

func TestStoreGivesUpOnlyAtShutdown(t *testing.T) {
	c := newTestConsumer(func(context.Context, *batch) (int64, error) { return 0, errors.New("database down") })
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	if c.store(ctx, threeFrames(t)) {
		t.Error("store() = true while the database was down, want false at shutdown")
	}
}

func TestStoreFallbackStopsAtShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	rows := 0
	c := newTestConsumer(func(_ context.Context, b *batch) (int64, error) {
		if b.len() > 1 {
			return 0, &pgconn.PgError{Code: "54000"} // send the batch to the fallback
		}
		rows++
		cancel() // shutdown arrives while the first row is being stored
		return 1, nil
	})
	if c.store(ctx, threeFrames(t)) || rows != 1 {
		t.Errorf("stored %d rows after shutdown began, want store() = false after the first", rows)
	}
}

// TestHealthzFailsWhileInsertsKeepFailing checks /healthz turns unhealthy
// once inserts have failed for the configured time (#84), and healthy again
// after one succeeds.
func TestHealthzFailsWhileInsertsKeepFailing(t *testing.T) {
	const after = 2 * time.Minute
	now := testTime
	var c *consumer[*batch]
	health := func() int {
		rec := httptest.NewRecorder()
		healthz(after, c).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil))
		return rec.Code
	}
	var got []int
	calls := 0
	c = newTestConsumer(func(_ context.Context, b *batch) (int64, error) {
		calls++
		switch calls {
		case 1:
			got = append(got, health())           // before any failure
			return 0, errors.New("database down") // failing from testTime
		case 2:
			now = testTime.Add(after - time.Nanosecond)
			got = append(got, health())
			return 0, errors.New("database down")
		case 3:
			now = testTime.Add(after)
			got = append(got, health())
			return 0, errors.New("database down")
		}
		return int64(b.len()), nil
	})
	c.now = func() time.Time { return now }
	if !c.store(t.Context(), threeFrames(t)) {
		t.Fatal("store() = false, want the batch stored on the fourth attempt")
	}
	got = append(got, health())
	want := []int{http.StatusOK, http.StatusOK, http.StatusServiceUnavailable, http.StatusOK}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("healthz before each attempt and after = %v, want %v", got, want)
	}
}

// TestHealthzCoversEveryConsumer checks /healthz turns unhealthy when either
// consumer's inserts keep failing: the alerts' as well as the frames'.
func TestHealthzCoversEveryConsumer(t *testing.T) {
	const after = 2 * time.Minute
	frames := newTestConsumer(nil)
	alerts := &consumer[*alertBatch]{now: func() time.Time { return testTime }, m: newMetrics().alerts, log: slog.New(slog.DiscardHandler)}
	health := func() int {
		rec := httptest.NewRecorder()
		healthz(after, frames, alerts).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil))
		return rec.Code
	}
	if code := health(); code != http.StatusOK {
		t.Errorf("healthz = %d with nothing failing, want 200", code)
	}
	since := testTime.Add(-after)
	alerts.failingSince.Store(&since)
	if code := health(); code != http.StatusServiceUnavailable {
		t.Errorf("healthz = %d with the alerts' inserts failing for %v, want 503", code, after)
	}
}

// TestDataErrorEndsAnOutage checks a data error, after inserts had been
// failing, counts as the database being back: it answered.
func TestDataErrorEndsAnOutage(t *testing.T) {
	now := testTime
	calls := 0
	var c *consumer[*batch]
	c = newTestConsumer(func(context.Context, *batch) (int64, error) {
		calls++
		switch calls {
		case 1:
			return 0, errors.New("database down")
		case 2:
			now = testTime.Add(time.Hour)
			if d := c.failingFor(); d != time.Hour {
				t.Errorf("failingFor() = %v while inserts failed, want 1h", d)
			}
		}
		// The batch, then each of its rows, rejected.
		return 0, &pgconn.PgError{Code: "54000"}
	})
	c.now = func() time.Time { return now }
	if !c.store(t.Context(), threeFrames(t)) {
		t.Fatal("store() = false")
	}
	if d := c.failingFor(); d != 0 {
		t.Errorf("failingFor() = %v after the database rejected rows, want 0: it answered", d)
	}
}
