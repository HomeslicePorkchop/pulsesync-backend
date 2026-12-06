package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn/redisconntest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

var testTime = time.Date(2026, 11, 6, 12, 0, 0, 123456789, time.UTC)

const testSkew = 5 * time.Minute

func frame() *pulsesyncv1.TelemetryFrame {
	return &pulsesyncv1.TelemetryFrame{
		DeviceId:     "sim-dev-00001",
		PatientId:    "sim-pat-00001",
		Seq:          4294967295,
		HeartRateBpm: proto.Float64(72.5),
		Spo2Percent:  proto.Float64(97),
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

func TestMemberRoundTrips(t *testing.T) {
	f := frame()
	got, err := parseMember(member(f, 0.1))
	if err != nil {
		t.Fatal(err)
	}
	want := Sample{DeviceID: "sim-dev-00001", Seq: 4294967295, SentAt: testTime, Value: 0.1}
	if got != want {
		t.Errorf("parseMember(member()) = %+v, want %+v", got, want)
	}
}

func TestMemberIdentifiesTheFrame(t *testing.T) {
	a := member(frame(), 72)
	restarted := frame()
	restarted.SentAt = timestamppb.New(testTime.Add(time.Hour)) // same seq after a simulator restart
	if a == member(restarted, 72) {
		t.Error("frames with the same seq but different sent_at share a member; the later one would be lost")
	}
	if a != member(frame(), 72) {
		t.Error("the same frame gave different members; a redelivery would be added twice")
	}
}

func TestParseMemberRejectsGarbage(t *testing.T) {
	for _, s := range []string{"", "a|b", "dev|x|1|2", "dev|1|x|2", "dev|1|2|x", "dev|4294967296|1|2", "a|1|2|3|4"} {
		if _, err := parseMember(s); err == nil {
			t.Errorf("parseMember(%q) succeeded, want an error", s)
		}
	}
}

func TestArrivalIsCappedAtTheWorkersClock(t *testing.T) {
	f := frame()
	if got := arrival(f, testTime.Add(time.Second)); !got.Equal(f.GetIngestedAt().AsTime()) {
		t.Errorf("arrival() = %v, want ingested_at", got)
	}
	f.IngestedAt = timestamppb.New(testTime.Add(4 * time.Minute)) // within skew, but in the future
	if got := arrival(f, testTime); !got.Equal(testTime) {
		t.Errorf("arrival() = %v, want the worker's clock %v", got, testTime)
	}
}

func TestWindowsAreCapped(t *testing.T) {
	if got := NewWindows(nil, time.Minute).maxReadings; got != 60*maxRate {
		t.Errorf("maxReadings = %d for a 60 s window, want %d", got, 60*maxRate)
	}
}

func TestKeyGroupsAPatientsWindows(t *testing.T) {
	if got := key("sim-pat-00001", SpO2); got != "window:{sim-pat-00001}:spo2" {
		t.Errorf("key() = %q", got)
	}
}

func TestReadingsSkipMissingVitals(t *testing.T) {
	f := frame()
	f.Spo2Percent = nil
	f.TemperatureCelsius = proto.Float64(0) // invalid, but present: not dropped here
	got := readings(f)
	if len(got) != 2 || got[0] != (reading{HeartRate, 72.5}) || got[1] != (reading{Temperature, 0}) {
		t.Errorf("readings() = %v, want heart rate and temperature only", got)
	}
}

func newTestConsumer(add addFunc) *consumer {
	return &consumer{add: add, maxSkew: testSkew, stepTimeout: stepTimeout, now: func() time.Time { return testTime }, m: newMetrics(), log: slog.New(slog.DiscardHandler)}
}

func TestDecodeSkipsInvalidRecords(t *testing.T) {
	c := newTestConsumer(nil)
	bad := frame()
	bad.PatientId = "pat|1"
	old := frame()
	old.IngestedAt = timestamppb.New(testTime.Add(-8 * 24 * time.Hour))
	old.SentAt = old.IngestedAt
	frames := c.decode([]*kgo.Record{
		{Value: []byte("not a frame")},
		{Value: marshal(t, bad)},
		{Value: marshal(t, old)},
		{Value: marshal(t, frame())},
	}, testTime)
	if len(frames) != 1 || frames[0].GetDeviceId() != "sim-dev-00001" {
		t.Fatalf("decode() kept %d frames, want only the valid one", len(frames))
	}
	for reason, want := range map[string]float64{
		telemetry.ReasonMalformed: 1, telemetry.ReasonPatientID: 1, telemetry.ReasonIngestedAtOutRange: 1,
	} {
		if got := testutil.ToFloat64(c.m.invalid.WithLabelValues(reason)); got != want {
			t.Errorf("invalid{reason=%q} = %v, want %v", reason, got, want)
		}
	}
}

func TestDecodeAcceptsABacklog(t *testing.T) {
	// Consumed six days after it arrived, e.g. after an outage.
	c := newTestConsumer(nil)
	if frames := c.decode([]*kgo.Record{{Value: marshal(t, frame())}}, testTime.Add(6*24*time.Hour)); len(frames) != 1 {
		t.Error("a frame from within the topic's retention was rejected")
	}
}

func TestWriteCountsNewAndDuplicateFrames(t *testing.T) {
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		return []bool{true, false, true}, 4, nil
	})
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{frame(), frame(), frame()}, testTime) {
		t.Fatal("process() = false")
	}
	if testutil.ToFloat64(c.m.windowed) != 2 || testutil.ToFloat64(c.m.duplicates) != 1 || testutil.ToFloat64(c.m.capTrimmed) != 4 {
		t.Error("want 2 windowed, 1 duplicate and 4 readings trimmed by the cap")
	}
}

func TestWriteRetriesUntilRedisIsBack(t *testing.T) {
	calls := 0
	c := newTestConsumer(func(_ context.Context, frames []*pulsesyncv1.TelemetryFrame, _ time.Time) ([]bool, int64, error) {
		calls++
		if calls < 3 {
			return nil, 0, errors.New("connection refused")
		}
		return make([]bool, len(frames)), 0, nil
	})
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime) || calls != 3 {
		t.Errorf("process() after %d calls, want success on the third", calls)
	}
	if testutil.ToFloat64(c.m.redisErrors) != 2 {
		t.Error("want 2 retried errors counted")
	}
}

func TestWriteGivesUpOnlyAtShutdown(t *testing.T) {
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		return nil, 0, errors.New("redis down")
	})
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	if c.process(ctx, []*pulsesyncv1.TelemetryFrame{frame()}, testTime) {
		t.Error("process() = true while Redis was down, want false at shutdown")
	}
}

func TestWriteFinishesTheBatchAtShutdown(t *testing.T) {
	// Shutdown begins while the batch is being written: the write isn't
	// abandoned, so the batch can be committed.
	ctx, cancel := context.WithCancel(t.Context())
	c := newTestConsumer(func(writeCtx context.Context, frames []*pulsesyncv1.TelemetryFrame, _ time.Time) ([]bool, int64, error) {
		cancel()
		if writeCtx.Err() != nil {
			return nil, 0, writeCtx.Err()
		}
		return make([]bool, len(frames)), 0, nil
	})
	if !c.process(ctx, []*pulsesyncv1.TelemetryFrame{frame()}, testTime) {
		t.Error("process() = false, want the in-flight write to finish")
	}
}

func TestLoadConfig(t *testing.T) {
	t.Setenv("REDIS_PASSWORD", "secret")
	t.Setenv("REDIS_TLS_CA_FILE", redisconntest.CAFile(t))
	t.Setenv("DATABASE_URL", "postgres://u:dbsecret@db/x")
	t.Setenv("KAFKA_SASL_USERNAME", "svc")
	t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
	t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
	for _, k := range []string{"WORKERS_METRICS_ADDR", "KAFKA_BROKERS", "WORKERS_GROUP", "REDIS_ADDR", "REDIS_SENTINEL_ADDRS", "REDIS_SENTINEL_MASTER", "WORKERS_BATCH_SIZE", "WORKERS_WINDOW",
		"WORKERS_MAX_SKEW", "WORKERS_THRESHOLDS_REFRESH", "WORKERS_ALERT_MAX_AGE", "WORKERS_ALERT_CLEAR_AFTER", "WORKERS_HEARTBEAT_TIMEOUT", "WORKERS_HEARTBEAT_INTERVAL", "WORKERS_HEARTBEAT_MAX_LAG", "WORKERS_THRESHOLDS_CACHE_MAX_AGE"} {
		t.Setenv(k, "")
	}
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MetricsAddr != ":9103" || cfg.Group != "workers" || cfg.Redis.Addr != "redis:6379" || cfg.Redis.Replicated() ||
		cfg.BatchSize != 1000 || cfg.Window != time.Minute || cfg.MaxSkew != 5*time.Minute ||
		cfg.ThresholdsRefresh != 30*time.Second || cfg.AlertMaxAge != 30*time.Second || cfg.AlertClearAfter != time.Minute ||
		cfg.HeartbeatTimeout != 5*time.Second || cfg.HeartbeatInterval != time.Second || cfg.HeartbeatMaxLag != 30*time.Second ||
		cfg.ThresholdsCacheMaxAge != 24*time.Hour ||
		strings.Join(cfg.KafkaBrokers, ",") != "kafka-1:9092,kafka-2:9092,kafka-3:9092" {
		t.Errorf("defaults = %+v", cfg)
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg), "secret") {
		t.Error("the Redis or database password printed")
	}
}

func TestLoadConfigRejectsBadValues(t *testing.T) {
	for name, env := range map[string][2]string{
		"no password":       {"REDIS_PASSWORD", ""},
		"no Redis CA":       {"REDIS_TLS_CA_FILE", ""},
		"batch 0":           {"WORKERS_BATCH_SIZE", "0"},
		"batch too big":     {"WORKERS_BATCH_SIZE", "10001"},
		"window too long":   {"WORKERS_WINDOW", "11m"},
		"window too short":  {"WORKERS_WINDOW", "500ms"},
		"window garbage":    {"WORKERS_WINDOW", "soon"},
		"skew too big":      {"WORKERS_MAX_SKEW", "2h"},
		"timeout too short": {"WORKERS_HEARTBEAT_TIMEOUT", "500ms"},
		"sweep too often":   {"WORKERS_HEARTBEAT_INTERVAL", "10ms"},
		"sweep too rarely":  {"WORKERS_HEARTBEAT_INTERVAL", "2m"},
		"sweep garbage":     {"WORKERS_HEARTBEAT_INTERVAL", "often"},
		"max lag too long":  {"WORKERS_HEARTBEAT_MAX_LAG", "2h"},
		"max lag too short": {"WORKERS_HEARTBEAT_MAX_LAG", "5s"},
		"max lag garbage":   {"WORKERS_HEARTBEAT_MAX_LAG", "a while"},
		"cache age short":   {"WORKERS_THRESHOLDS_CACHE_MAX_AGE", "30s"},
		"cache age long":    {"WORKERS_THRESHOLDS_CACHE_MAX_AGE", "721h"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("REDIS_PASSWORD", "secret")
			t.Setenv("REDIS_TLS_CA_FILE", redisconntest.CAFile(t))
			t.Setenv("DATABASE_URL", "postgres://db")
			t.Setenv("KAFKA_SASL_USERNAME", "svc")
			t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
			t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
			t.Setenv(env[0], env[1])
			if _, err := LoadConfig(); err == nil {
				t.Errorf("%s=%q was accepted", env[0], env[1])
			}
		})
	}
}
