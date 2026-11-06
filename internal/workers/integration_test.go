package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
)

// The integration tests run against the stack from `make up`: they produce
// records straight to the telemetry topic and check what the workers
// container writes to Redis. Run them with `make test-integration`; they're
// skipped otherwise.
type stack struct {
	brokers []string
	kafka   *kgo.Client
	rdb     *redis.Client
	// promURL is Prometheus, which scrapes the workers (their metrics port
	// isn't published); empty skips the checks that need it.
	promURL string
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	brokers, redisAddr, envFile := os.Getenv("KAFKA_TEST_BROKERS"), os.Getenv("WORKERS_TEST_REDIS_ADDR"), os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{"KAFKA_TEST_BROKERS": brokers, "WORKERS_TEST_REDIS_ADDR": redisAddr, "INGEST_TEST_ENV_FILE": envFile} {
		if v == "" {
			t.Skipf("%s isn't set: these tests need the stack from `make up`; run `make test-integration`", name)
		}
	}
	password := os.Getenv("REDIS_PASSWORD")
	if password == "" {
		password = readEnvFile(t, envFile)["REDIS_PASSWORD"]
	}
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr, Password: password})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(t.Context()).Err(); err != nil {
		t.Fatalf("connect to Redis: %v", err)
	}
	kafka, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.DefaultProduceTopic(Topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kafka.Close)
	return stack{brokers: strings.Split(brokers, ","), kafka: kafka, rdb: rdb, promURL: os.Getenv("WORKERS_TEST_PROMETHEUS_URL")}
}

// readEnvFile parses KEY=value lines, ignoring comments and blank lines.
func readEnvFile(t *testing.T, path string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // path from the environment
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		if k, v, ok := strings.Cut(line, "="); ok && !strings.HasPrefix(line, "#") {
			env[k] = v
		}
	}
	return env
}

func (s stack) produce(t *testing.T, values ...[]byte) {
	t.Helper()
	for _, v := range values {
		if err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Key: []byte("it"), Value: v}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

// testPatient returns a patient ID no other test or simulator uses, and
// deletes its windows afterwards.
func (s stack) testPatient(t *testing.T) string {
	t.Helper()
	patient := fmt.Sprintf("it-workers-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() {
		_ = s.rdb.Del(context.Background(), key(patient, HeartRate), key(patient, SpO2), key(patient, Temperature)).Err()
	})
	return patient
}

// liveFrame returns a frame for patient sent and ingested just now.
func liveFrame(patient string, seq uint32, hr float64) *pulsesyncv1.TelemetryFrame {
	now := time.Now()
	return &pulsesyncv1.TelemetryFrame{
		DeviceId: "it-dev", PatientId: patient, Seq: seq, HeartRateBpm: proto.Float64(hr),
		SentAt: timestamppb.New(now), IngestedAt: timestamppb.New(now),
	}
}

// windowLen waits until the key has at least want members (or 20 s pass) and
// returns how many it has.
func (s stack) windowLen(t *testing.T, k string, want int64) int64 {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		n, err := s.rdb.ZCard(t.Context(), k).Result()
		if err != nil {
			t.Fatal(err)
		}
		if n >= want || time.Now().After(deadline) {
			return n
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func TestIntegrationWindowsAddReadAndTrim(t *testing.T) {
	s := integrationStack(t)
	patient := s.testPatient(t)
	w := NewWindows(s.rdb, 10*time.Second)
	base := time.Now().Truncate(time.Second)
	// at returns frame seq, ingested offset after base.
	at := func(seq uint32, offset time.Duration, hr float64) *pulsesyncv1.TelemetryFrame {
		f := liveFrame(patient, seq, hr)
		f.IngestedAt = timestamppb.New(base.Add(offset))
		f.SentAt = f.IngestedAt
		return f
	}
	add := func(now time.Time, frames ...*pulsesyncv1.TelemetryFrame) []bool {
		t.Helper()
		isNew, _, err := w.Add(t.Context(), frames, now)
		if err != nil {
			t.Fatal(err)
		}
		return isNew
	}
	read := func() []Sample {
		t.Helper()
		got, err := w.Read(t.Context(), patient, HeartRate, base.Add(-time.Hour), base.Add(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	// The third is the first again; within one pipeline the second ZADD sees it.
	if isNew := add(base.Add(time.Second), at(1, 0, 70), at(2, time.Second, 71), at(1, 0, 70)); !isNew[0] || !isNew[1] || isNew[2] {
		t.Errorf("isNew = %v, want [true true false]", isNew)
	}
	if isNew := add(base.Add(time.Second), at(2, time.Second, 71)); isNew[0] {
		t.Error("a redelivered frame was reported as new")
	}
	got := read()
	if len(got) != 2 || got[0].Seq != 1 || got[0].Value != 70 || !got[0].At.Equal(base) || !got[0].SentAt.Equal(base) || got[1].Value != 71 {
		t.Errorf("Read() = %+v, want seq 1 (70) and seq 2 (71)", got)
	}

	// A device clock 4 minutes fast, and a record claiming to arrive 4 minutes
	// from now: neither trims the current readings.
	fast := at(3, 2*time.Second, 72)
	fast.SentAt = timestamppb.New(base.Add(4 * time.Minute))
	future := at(4, 4*time.Minute, 73)
	future.SentAt = future.IngestedAt
	add(base.Add(2*time.Second), fast, future)
	if got := read(); len(got) != 4 || !got[3].At.Equal(base.Add(2*time.Second)) {
		t.Errorf("Read() = %+v after skewed frames, want all 4 readings, the future one at the worker's clock", got)
	}

	// 13 s in: the readings that arrived up to 2 s are more than the 10 s
	// window older and are trimmed; one that arrived at 3 s, exactly 10 s
	// older, is kept.
	add(base.Add(3*time.Second), at(5, 3*time.Second, 74))
	add(base.Add(13*time.Second), at(6, 13*time.Second, 75))
	if got := read(); len(got) != 2 || got[0].Seq != 5 || got[1].Seq != 6 {
		t.Errorf("Read() = %+v after the window moved on, want the reading exactly 10 s older and the newest", got)
	}
	if ttl := s.rdb.PTTL(t.Context(), key(patient, HeartRate)).Val(); ttl <= 10*time.Second || ttl > 20*time.Second {
		t.Errorf("window TTL = %v, want twice the 10 s window", ttl)
	}
}

func TestIntegrationWindowsAreCapped(t *testing.T) {
	// Records that all claim the same arrival time are never trimmed by time;
	// the cap still bounds the window.
	s := integrationStack(t)
	patient := s.testPatient(t)
	w := NewWindows(s.rdb, time.Second)
	now := time.Now()
	frames := make([]*pulsesyncv1.TelemetryFrame, 0, 3*maxRate)
	for seq := range uint32(3 * maxRate) {
		f := liveFrame(patient, seq, 60)
		f.IngestedAt = timestamppb.New(now)
		frames = append(frames, f)
	}
	_, capTrimmed, err := w.Add(t.Context(), frames, now)
	if err != nil {
		t.Fatal(err)
	}
	if n := s.rdb.ZCard(t.Context(), key(patient, HeartRate)).Val(); n != maxRate {
		t.Errorf("%d readings in a 1 s window, want the cap of %d", n, maxRate)
	}
	if capTrimmed != 2*maxRate {
		t.Errorf("Add() reported %d readings trimmed by the cap, want %d", capTrimmed, 2*maxRate)
	}
	// All share one arrival time, so Redis orders them by member; only the
	// count is checked.
	got, err := w.Read(t.Context(), patient, HeartRate, now.Add(-time.Second), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != maxRate {
		t.Errorf("Read() returned %d readings, want %d", len(got), maxRate)
	}
}

func TestIntegrationWorkersWindowEveryFrameOnce(t *testing.T) {
	s := integrationStack(t)
	patient := s.testPatient(t)
	frames := make([][]byte, 0, 6)
	for seq := range uint32(5) {
		b, err := proto.Marshal(liveFrame(patient, seq+1, 60+float64(seq)))
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, b)
	}
	before := s.duplicates(t)
	// A bad record first, then the frames and the same frame produced again,
	// as after a producer retry.
	frames = append(frames, frames[2])
	s.produce(t, append([][]byte{[]byte("not a frame")}, frames...)...)

	if n := s.windowLen(t, key(patient, HeartRate), 5); n != 5 {
		t.Fatalf("%d readings in the window, want the 5 distinct frames", n)
	}
	if s.promURL == "" {
		t.Skip("WORKERS_TEST_PROMETHEUS_URL isn't set; can't check that the duplicate was counted")
	}
	deadline := time.Now().Add(20 * time.Second) // scraped every 5 s
	for s.duplicates(t) < before+1 && time.Now().Before(deadline) {
		time.Sleep(time.Second)
	}
	if after := s.duplicates(t); after < before+1 {
		t.Errorf("workers_frames_duplicate_total went from %v to %v, want the second copy counted", before, after)
	}
}

// duplicates returns sum(workers_frames_duplicate_total) from Prometheus, or
// 0 without Prometheus.
func (s stack) duplicates(t *testing.T) float64 {
	t.Helper()
	if s.promURL == "" {
		return 0
	}
	resp, err := http.Get(s.promURL + "/api/v1/query?query=" + url.QueryEscape("sum(workers_frames_duplicate_total)")) //nolint:gosec,noctx // test URL from the environment
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var body struct {
		Data struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	if len(body.Data.Result) == 0 {
		return 0
	}
	v, _ := body.Data.Result[0].Value[1].(string)
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// TestIntegrationCommitsOnlyWrittenBatches runs the consumer loop against the
// real broker in a fresh group: while every window write fails the test's
// frames aren't committed, and once writes succeed they are. Other packages'
// tests produce to the topic concurrently, so only the offsets of this test's
// own records are checked.
func TestIntegrationCommitsOnlyWrittenBatches(t *testing.T) {
	s := integrationStack(t)
	group := fmt.Sprintf("it-workers-commit-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	adm := kadm.NewClient(s.kafka)
	t.Cleanup(func() { _, _ = adm.DeleteGroup(context.Background(), group) })
	// Start the group at the current end, so AtEnd doesn't skip the frames
	// produced next.
	ends, err := adm.ListEndOffsets(t.Context(), Topic)
	if err != nil {
		t.Fatal(err)
	}
	if err := adm.CommitAllOffsets(t.Context(), group, ends.Offsets()); err != nil {
		t.Fatal(err)
	}
	// One key of its own, so all the test's frames land on one partition.
	patient := s.testPatient(t)
	const n = 5
	var partition int32
	var first, last int64
	for seq := range uint32(n) {
		b, err := proto.Marshal(liveFrame(patient, seq+1, 60))
		if err != nil {
			t.Fatal(err)
		}
		r, err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Key: []byte(patient), Value: b}).First()
		if err != nil {
			t.Fatal(err)
		}
		if seq == 0 {
			partition, first = r.Partition, r.Offset
		}
		last = r.Offset
	}
	committed := func() int64 {
		fetched, err := adm.FetchOffsets(t.Context(), group)
		if err != nil {
			t.Fatal(err)
		}
		o, _ := fetched.Lookup(Topic, partition)
		return o.At
	}

	consume := func(add addFunc, until func() bool) {
		t.Helper()
		cl, err := kafkagroup.NewClient(s.brokers, group, Topic, kgo.NewOffset().AtEnd(), kgo.RewindOffset(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		c := &consumer{kafka: cl, add: add, batchSize: 100, maxSkew: 5 * time.Minute,
			now: time.Now, m: newMetrics(), log: slog.New(slog.DiscardHandler)}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- c.run(ctx) }()
		deadline := time.Now().Add(20 * time.Second)
		for !until() && time.Now().Before(deadline) {
			time.Sleep(100 * time.Millisecond)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		cl.Close()
	}

	var attempts atomic.Int32
	consume(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		attempts.Add(1)
		return nil, 0, errors.New("redis down")
	}, func() bool { return attempts.Load() >= 3 })
	if attempts.Load() == 0 {
		t.Fatal("the consumer never tried to write")
	}
	if got := committed(); got > first {
		t.Fatalf("committed up to offset %d on partition %d while every write failed, want at most %d (the test's first frame)", got, partition, first)
	}

	w := NewWindows(s.rdb, time.Minute)
	consume(w.Add, func() bool { return committed() > last })
	if got := committed(); got <= last {
		t.Errorf("committed up to offset %d on partition %d after the write succeeded, want past %d (the test's last frame)", got, partition, last)
	}
}

// TestIntegrationShutdownLeavesTheGroup runs the consumer loop against the real
// broker with Run's client options, cancels it, and checks that it stops and
// leaves its group promptly.
func TestIntegrationShutdownLeavesTheGroup(t *testing.T) {
	s := integrationStack(t)
	group := fmt.Sprintf("it-workers-shutdown-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	cl, err := kafkagroup.NewClient(s.brokers, group, Topic, kgo.NewOffset().AtEnd(), kgo.RewindOffset(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = kadm.NewClient(s.kafka).DeleteGroup(context.Background(), group)
	})
	c := &consumer{kafka: cl, add: NewWindows(s.rdb, time.Minute).Add, batchSize: 100, maxSkew: 5 * time.Minute,
		now: time.Now, m: newMetrics(), log: slog.New(slog.DiscardHandler)}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.run(ctx) }()
	time.Sleep(3 * time.Second) // joined the group and polling
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run() = %v, want nil after cancel", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run() didn't return after cancel")
	}
	closed := make(chan struct{})
	go func() {
		cl.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("closing the client (leaving the group) hung after run returned")
	}
}
