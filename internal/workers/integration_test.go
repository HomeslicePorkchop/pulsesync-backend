package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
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
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/promtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn/redisconntest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/stacktest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/workers/workerstest"
)

// The integration tests run against the stack from `make up`: they produce
// records straight to the telemetry topic and check what the workers
// container writes to Redis. Run them with `make test-integration`; they're
// skipped otherwise.
type stack struct {
	brokers []string
	// auth connects to Kafka as the integration tests' user.
	auth  []kgo.Opt
	kafka *kgo.Client
	rdb   *redis.Client
	// promURL is Prometheus, which scrapes the workers (their metrics port
	// isn't published); empty skips the checks that need it.
	promURL string
	// env is infra/.env.
	env map[string]string
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	brokers, redisAddr, envFile := os.Getenv("KAFKA_TEST_BROKERS"), os.Getenv("WORKERS_TEST_REDIS_ADDR"), os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{"KAFKA_TEST_BROKERS": brokers, "WORKERS_TEST_REDIS_ADDR": redisAddr, "INGEST_TEST_ENV_FILE": envFile} {
		if v == "" {
			t.Skipf("%s isn't set: these tests need the stack from `make up`; run `make test-integration`", name)
		}
	}
	env := stacktest.ReadEnvFile(t, envFile)
	password := os.Getenv("REDIS_PASSWORD")
	if password == "" {
		password = env["REDIS_PASSWORD"]
	}
	rdb := redisconntest.Primary(t, redisAddr, password)
	auth := kafkaauthtest.Tests(t, env)
	kafka, err := kgo.NewClient(append(auth, kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.DefaultProduceTopic(Topic))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kafka.Close)
	return stack{brokers: strings.Split(brokers, ","), auth: auth, kafka: kafka, rdb: rdb, promURL: os.Getenv("TEST_PROMETHEUS_URL"), env: env}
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
// deletes its windows afterwards, and the running workers' heartbeat state
// for its device, testDevice(patient) (#106).
func (s stack) testPatient(t *testing.T) string {
	t.Helper()
	patient := fmt.Sprintf("it-workers-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() {
		ctx := context.Background()
		_ = s.rdb.Del(ctx, key(patient, HeartRate), key(patient, SpO2), key(patient, Temperature)).Err()
		// SCAN, not KEYS: the tests' Redis user can't run @dangerous commands.
		iter := s.rdb.Scan(ctx, 0, "alert:{"+patient+"}:*", 100).Iterator()
		keys := slices.Collect(iter.Vals(ctx))
		if iter.Err() == nil && len(keys) > 0 {
			_ = s.rdb.Del(ctx, keys...).Err()
		}
	})
	// Registered last, so it runs first: the deletes above wait until the
	// workers have caught up, and can't be undone by the test's last frames.
	workerstest.ForgetDevices(t, s.env, testDevice(patient))
	return patient
}

// testDevice is the device liveFrame sends patient's frames as.
func testDevice(patient string) string { return patient + "-dev" }

// liveFrame returns a frame for patient sent and ingested just now.
func liveFrame(patient string, seq uint32, hr float64) *pulsesyncv1.TelemetryFrame {
	now := time.Now()
	return &pulsesyncv1.TelemetryFrame{
		DeviceId: testDevice(patient), PatientId: patient, Seq: seq, HeartRateBpm: proto.Float64(hr),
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

// TestIntegrationReplicaConfirmsWrites checks the stack's Redis replica
// acknowledges the workers' replica barrier, so their batches are committed
// only once the replica holds them, and that the barrier can read the
// primary's replication ID as the services' Redis user (#139).
func TestIntegrationReplicaConfirmsWrites(t *testing.T) {
	s := integrationStack(t)
	acked, id, err := probeReplica(t.Context(), s.rdb, replicaWaitTimeout)
	if err != nil || acked < 1 || id == "" {
		t.Fatalf("probeReplica() = %d, %q, %v; want at least one replica acknowledging and a replication ID", acked, id, err)
	}
	b, err := newReplicaBarrier(t.Context(), s.rdb)
	if err != nil {
		t.Fatal(err)
	}
	if r, err := b.check(t.Context()); r != replicaConfirmed || err != nil {
		t.Errorf("check() = %v, %v; want confirmed", r, err)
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
		t.Skip("TEST_PROMETHEUS_URL isn't set; can't check that the duplicate was counted")
	}
	deadline := time.Now().Add(20 * time.Second) // scraped every 5 s
	for s.duplicates(t) < before+1 && time.Now().Before(deadline) {
		time.Sleep(time.Second)
	}
	if after := s.duplicates(t); after < before+1 {
		t.Errorf("workers_frames_duplicate_total went from %v to %v, want the second copy counted", before, after)
	}
}

// duplicates returns sum(workers_frames_duplicate_total) from Prometheus as of
// a scrape of every workers instance that started after the call (see
// promtest.Metric), so each call takes up to a scrape interval; or 0 without
// Prometheus.
func (s stack) duplicates(t *testing.T) float64 {
	t.Helper()
	if s.promURL == "" {
		return 0
	}
	return promtest.Metric(t, s.promURL, "workers", "workers_frames_duplicate_total")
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
		cl, err := kafkagroup.NewClient(s.brokers, group, Topic, kgo.NewOffset().AtEnd(), kgo.RewindOffset(time.Minute), func() {}, s.auth...)
		if err != nil {
			t.Fatal(err)
		}
		c := &consumer{kafka: cl, add: add, batchSize: 100, maxSkew: 5 * time.Minute, stepTimeout: stepTimeout,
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

// testWindows returns windows whose open conditions are in a sorted set of
// the test's own, which the running workers' closer doesn't see.
func (s stack) testWindows(t *testing.T) *Windows {
	t.Helper()
	w := NewWindows(s.rdb, time.Minute)
	w.conditions = fmt.Sprintf("it-alert-conditions-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() { s.rdb.Del(context.Background(), w.conditions) })
	return w
}

// TestIntegrationClaimConditions runs claimScript and sentScript against
// Redis, whose clock they use, with the policy's times scaled down.
func TestIntegrationClaimConditions(t *testing.T) {
	s := integrationStack(t)
	patient := s.testPatient(t)
	w := s.testWindows(t)
	k := conditionKey(patient, spo2Critical)
	p := claimPolicy{clearAfter: time.Minute, takeOver: 500 * time.Millisecond, renotify: 1500 * time.Millisecond}
	try := func(ids ...string) []bool {
		t.Helper()
		claims := make([]claim, len(ids))
		for i, id := range ids {
			claims[i] = claim{k, id}
		}
		got, err := w.claimConditions(t.Context(), claims, p)
		if err != nil {
			t.Fatal(err)
		}
		ok := make([]bool, len(got))
		for i, g := range got {
			if g.closed != "" {
				t.Errorf("claim %s closed condition %s, want none closed", ids[i], g.closed)
			}
			ok[i] = g.ok
		}
		return ok
	}
	sent := func(id string) {
		t.Helper()
		if err := w.markSent(t.Context(), []claim{{k, id}}); err != nil {
			t.Fatal(err)
		}
	}
	state := func() string { return strings.SplitN(s.rdb.Get(t.Context(), k).Val(), ":", 2)[0] }

	// The first breach opens the condition; a second in the same batch, and
	// another while the first is still unpublished, are suppressed.
	if got := try("aa", "bb"); !got[0] || got[1] {
		t.Fatalf("claims = %v, want the first granted and the second suppressed", got)
	}
	if got := try("cc"); got[0] {
		t.Error("a breach was granted within the takeover time of an unpublished claim")
	}
	// The triggering frame redelivered: granted again, to republish.
	if got := try("aa"); !got[0] {
		t.Error("the redelivered trigger wasn't granted")
	}
	// Its worker died before publishing: past the takeover time, a later
	// breach takes over.
	time.Sleep(600 * time.Millisecond)
	if got := try("dd"); !got[0] {
		t.Fatal("a breach couldn't take over a claim left unpublished past the takeover time")
	}
	sent("aa") // the old claim's late success doesn't mark the new one sent
	if state() != "pending" {
		t.Error("markSent for a replaced claim changed the condition")
	}
	sent("dd")
	if state() != "sent" {
		t.Errorf("state = %q after markSent, want sent", state())
	}
	// Published: later breaches are suppressed, even past the takeover time...
	time.Sleep(600 * time.Millisecond)
	if got := try("ee"); got[0] {
		t.Error("a breach was granted after the condition's alert was published")
	}
	// ...until the renotify time, when the ongoing condition alerts again.
	time.Sleep(time.Second)
	if got := try("ff"); !got[0] {
		t.Error("an ongoing condition didn't alert again after the renotify time")
	}
	if ttl := s.rdb.PTTL(t.Context(), k).Val(); ttl <= 50*time.Second+conditionGrace || ttl > time.Minute+conditionGrace {
		t.Errorf("condition TTL = %v, want refreshed to the 60 s clear time plus the grace", ttl)
	}
	closesAt := time.UnixMilli(int64(s.rdb.ZScore(t.Context(), w.conditions, k).Val()))
	if until := time.Until(closesAt); until <= 50*time.Second || until > time.Minute+5*time.Second {
		t.Errorf("condition closes in %v, want the 60 s clear time", until)
	}
	// A claim time ahead of Redis's clock (it stepped back) counts as expired.
	s.rdb.Set(t.Context(), k, fmt.Sprintf("sent:ab:%d", time.Now().Add(time.Hour).UnixMilli()), time.Minute)
	if got := try("ac"); !got[0] {
		t.Error("a claim from the future kept the condition silent")
	}
}

// TestIntegrationCloseConditions runs the closing scripts and claimScript's
// handling of closed conditions against Redis, with a 1 s clear time.
func TestIntegrationCloseConditions(t *testing.T) {
	s := integrationStack(t)
	patient := s.testPatient(t)
	w := s.testWindows(t)
	k := conditionKey(patient, spo2Critical)
	// The takeover time outlasts the breaches below, which would otherwise
	// take over aa, never marked sent.
	p := claimPolicy{clearAfter: time.Second, takeOver: 2 * time.Second, renotify: time.Hour}
	try := func(id string) granted {
		t.Helper()
		got, err := w.claimConditions(t.Context(), []claim{{k, id}}, p)
		if err != nil {
			t.Fatal(err)
		}
		return got[0]
	}
	take := func() []closing {
		t.Helper()
		cs, err := w.takeDue(t.Context(), 10, p.takeOver)
		if err != nil {
			t.Fatal(err)
		}
		return cs
	}

	if !try("aa").ok {
		t.Fatal("the first breach wasn't granted")
	}
	if cs := take(); len(cs) != 0 {
		t.Fatalf("took %v before the clear time", cs)
	}
	// Breaches keep it open past the clear time from the first.
	for range 3 {
		time.Sleep(300 * time.Millisecond)
		if g := try("bb"); g.ok {
			t.Fatal("a breach of the open condition was granted")
		}
	}
	if cs := take(); len(cs) != 0 {
		t.Fatalf("took %v while breaches kept the condition open", cs)
	}
	time.Sleep(1200 * time.Millisecond)
	cs := take()
	if len(cs) != 1 || cs[0].key != k || cs[0].alertID != "aa" || time.Since(cs[0].at) > 5*time.Second {
		t.Fatalf("took %v, want the condition with its alert aa", cs)
	}
	if again := take(); len(again) != 0 {
		t.Errorf("took %v again within the takeover time", again)
	}
	// A closer that died is replaced after the takeover time.
	time.Sleep(2200 * time.Millisecond)
	if again := take(); len(again) != 1 || again[0].alertID != "aa" {
		t.Fatalf("took %v after the takeover time, want the condition again", again)
	}
	// A breach while it's closing opens a new condition, which the old
	// close then leaves alone.
	if g := try("cc"); !g.ok || g.closed != "" {
		t.Errorf("breach while closing = %+v, want granted with nothing for it to close", g)
	}
	if err := w.markClosed(t.Context(), cs); err != nil {
		t.Fatal(err)
	}
	if v := s.rdb.Get(t.Context(), k).Val(); !strings.HasPrefix(v, "pending:cc:") {
		t.Errorf("condition = %q after the old close finished, want the new one", v)
	}
	if s.rdb.ZScore(t.Context(), w.conditions, k).Err() != nil {
		t.Error("the old close removed the new condition's close time")
	}
	// Past its clear time, a breach before the closer gets there reopens it
	// and closes the old one itself.
	time.Sleep(1200 * time.Millisecond)
	if g := try("dd"); !g.ok || g.closed != "cc" {
		t.Errorf("breach after the clear time = %+v, want granted, closing cc", g)
	}
	time.Sleep(1200 * time.Millisecond)
	cs = take()
	if len(cs) != 1 || cs[0].alertID != "dd" {
		t.Fatalf("took %v, want dd", cs)
	}
	if err := w.markClosed(t.Context(), cs); err != nil {
		t.Fatal(err)
	}
	if s.rdb.Exists(t.Context(), k).Val() != 0 || s.rdb.ZScore(t.Context(), w.conditions, k).Err() == nil {
		t.Error("a closed condition left its key or close time behind")
	}
	if !try("ee").ok {
		t.Error("a breach after the close wasn't granted")
	}
	// A key gone (its TTL ran out) leaves nothing to close.
	s.rdb.Del(t.Context(), k)
	time.Sleep(1200 * time.Millisecond)
	if cs := take(); len(cs) != 0 {
		t.Errorf("took %v with the key gone", cs)
	}
	if s.rdb.ZScore(t.Context(), w.conditions, k).Err() == nil {
		t.Error("a close time with no key was kept")
	}
}

// TestIntegrationCriticalFrameRaisesOneAlert is #7's acceptance test: a
// critical frame produced to the telemetry topic yields exactly one alert on
// the alerts topic from the workers container, with a second breaching frame
// suppressed. Delivering the trigger again republishes the same alert, once.
func TestIntegrationCriticalFrameRaisesOneAlert(t *testing.T) {
	s := integrationStack(t)
	patient := s.testPatient(t)
	adm := kadm.NewClient(s.kafka)
	ends, err := adm.ListEndOffsets(t.Context(), AlertsTopic)
	if err != nil {
		t.Fatal(err)
	}
	from := map[string]map[int32]kgo.Offset{AlertsTopic: {}}
	ends.Each(func(o kadm.ListedOffset) { from[AlertsTopic][o.Partition] = kgo.NewOffset().At(o.Offset) })
	cl, err := kgo.NewClient(append(slices.Clip(s.auth), kgo.SeedBrokers(s.brokers...), kgo.ConsumePartitions(from))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	var alerts []*pulsesyncv1.Alert
	collect := func(d time.Duration) {
		t.Helper()
		deadline := time.Now().Add(d)
		for time.Now().Before(deadline) {
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			fetches := cl.PollFetches(ctx)
			cancel()
			fetches.EachRecord(func(r *kgo.Record) {
				// Other packages' tests, run in parallel, produce records
				// that aren't alerts (persist's "not an alert").
				var a pulsesyncv1.Alert
				if proto.Unmarshal(r.Value, &a) != nil {
					return
				}
				// The test device's disconnect alert, once it falls silent,
				// isn't the one under test.
				if a.GetPatientId() == patient && a.GetMetric() != pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION {
					alerts = append(alerts, &a)
				}
			})
		}
	}

	critical := func(seq uint32) []byte {
		f := liveFrame(patient, seq, 70)
		f.Spo2Percent = proto.Float64(84)
		b, err := proto.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	first := critical(1)
	s.produce(t, first, critical(2))
	collect(8 * time.Second)
	if len(alerts) != 1 {
		t.Fatalf("%d alerts for the patient, want exactly 1", len(alerts))
	}
	a := alerts[0]
	if a.GetMetric() != pulsesyncv1.Metric_METRIC_SPO2 || a.GetSeverity() != pulsesyncv1.Severity_SEVERITY_CRITICAL ||
		a.GetValue() != 84 || a.GetThreshold() != 90 {
		t.Errorf("alert = %v, want SpO2 critical, 84 below 90", a)
	}
	h := a.GetHops()
	if h.GetSentAt() == nil || h.GetIngestedAt() == nil || h.GetConsumedAt() == nil || h.GetDetectedAt() == nil {
		t.Errorf("hops = %v, want sent, ingested, consumed and detected times", h)
	}

	s.produce(t, first)
	collect(5 * time.Second)
	if len(alerts) != 2 {
		t.Errorf("%d alerts after the trigger was delivered again, want its alert republished once", len(alerts))
	}
	for _, again := range alerts[1:] {
		if again.GetAlertId() != a.GetAlertId() {
			t.Errorf("a redelivered trigger raised a new alert %s, want only %s again", again.GetAlertId(), a.GetAlertId())
		}
	}
}

// TestIntegrationShutdownLeavesTheGroup runs the consumer loop against the real
// broker with Run's client options, cancels it, and checks that it stops and
// leaves its group promptly.
func TestIntegrationShutdownLeavesTheGroup(t *testing.T) {
	s := integrationStack(t)
	group := fmt.Sprintf("it-workers-shutdown-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	cl, err := kafkagroup.NewClient(s.brokers, group, Topic, kgo.NewOffset().AtEnd(), kgo.RewindOffset(time.Minute), func() {}, s.auth...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = kadm.NewClient(s.kafka).DeleteGroup(context.Background(), group)
	})
	c := &consumer{kafka: cl, add: NewWindows(s.rdb, time.Minute).Add, batchSize: 100, maxSkew: 5 * time.Minute, stepTimeout: stepTimeout,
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

// testDevices returns heartbeat state with its own due set, out of the
// running workers' way, and deletes it and the test's device keys afterwards.
func (s stack) testDevices(t *testing.T, timeout time.Duration, devices ...string) *Devices {
	t.Helper()
	d := NewDevices(s.rdb, timeout, slog.New(slog.DiscardHandler))
	d.due = fmt.Sprintf("it-device-heartbeats-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() {
		ctx := context.Background()
		s.rdb.Del(ctx, d.due)
		for _, id := range devices {
			s.rdb.Del(ctx, deviceKey(id))
		}
	})
	return d
}

// TestIntegrationHeartbeatScripts runs seenScript, takeScript, downScript
// and doneScript against Redis, whose clock they use, with the timeout,
// takeover and renotify times scaled down. Frames are dated when they're
// recorded, as a worker caps their arrival at its clock.
func TestIntegrationHeartbeatScripts(t *testing.T) {
	s := integrationStack(t)
	patient := s.testPatient(t)
	dev := fmt.Sprintf("it-hb-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	d := s.testDevices(t, time.Second, dev)
	const takeOver, renotify = 2 * time.Second, time.Second
	var takeUpTo func(time.Time) []silent
	newFrame := func() *pulsesyncv1.TelemetryFrame {
		at := time.Now().Truncate(time.Microsecond)
		return &pulsesyncv1.TelemetryFrame{DeviceId: dev, PatientId: patient, Seq: 1, SentAt: timestamppb.New(at), IngestedAt: timestamppb.New(at)}
	}
	seen := func(f *pulsesyncv1.TelemetryFrame) []reconnect {
		t.Helper()
		rs, err := d.seen(t.Context(), []*pulsesyncv1.TelemetryFrame{f}, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return rs
	}
	take := func() []silent { return takeUpTo(time.Now().Add(time.Hour)) }
	takeUpTo = func(upTo time.Time) []silent {
		t.Helper()
		got, err := d.takeDue(t.Context(), 10, takeOver, upTo)
		if err != nil {
			t.Fatal(err)
		}
		if len(got.dropped) != 0 {
			t.Fatalf("dropped %v", got.dropped)
		}
		return got.silent
	}
	markDown := func(ss []silent, alertID string) []bool {
		t.Helper()
		for i := range ss {
			ss[i].alertID = alertID
		}
		ours, err := d.markDown(t.Context(), ss, renotify)
		if err != nil {
			t.Fatal(err)
		}
		return ours
	}
	hget := func(field string) string { return s.rdb.HGet(t.Context(), deviceKey(dev), field).Val() }

	f1 := newFrame()
	if rs := seen(f1); len(rs) != 0 {
		t.Fatalf("a new device reconnected: %v", rs)
	}
	if ss := take(); len(ss) != 0 {
		t.Fatalf("took %v before the timeout", ss)
	}
	time.Sleep(1200 * time.Millisecond)
	// Due by now, but not by the time the workers have caught up to (#100):
	// its frames since may still be on the topic.
	if ss := takeUpTo(f1.GetIngestedAt().AsTime().Add(500 * time.Millisecond)); len(ss) != 0 {
		t.Fatalf("took %v, due by now but not by the time caught up to", ss)
	}
	ss := take()
	if len(ss) != 1 || ss[0].deviceID != dev || ss[0].patientID != patient || ss[0].down || ss[0].alerts != 0 ||
		!ss[0].seen.Equal(f1.GetIngestedAt().AsTime()) || !ss[0].sentAt.Equal(f1.GetSentAt().AsTime()) || time.Since(ss[0].taken) > 5*time.Second {
		t.Fatalf("took %+v, want the device online with its last frame", ss)
	}
	if again := take(); len(again) != 0 {
		t.Errorf("took %v again within the takeover time", again)
	}
	if ours := markDown(ss, "aa"); !ours[0] {
		t.Error("markDown said another sweep took the device")
	}
	if st, aid := hget("state"), hget("aid"); st != "down" || aid != "aa" {
		t.Errorf("state, aid = %q, %q after its alert was published, want down, aa", st, aid)
	}

	// It alerts again after renotify; a frame while that's in flight ends
	// the silence, naming both the published alert and the one in flight.
	time.Sleep(1200 * time.Millisecond)
	ss = take()
	if len(ss) != 1 || !ss[0].down || ss[0].alerts != 1 {
		t.Fatalf("took %+v after the renotify time, want the device down with one alert", ss)
	}
	f2 := newFrame()
	rs := seen(f2)
	if len(rs) != 1 || rs[0].deviceID != dev || rs[0].patientID != patient || rs[0].published != "aa" || rs[0].inflight != 1 ||
		!rs[0].silentSince.Equal(f1.GetIngestedAt().AsTime()) || !rs[0].seen.Equal(f2.GetIngestedAt().AsTime()) {
		t.Fatalf("reconnects = %+v, want the silence since f1 with aa published and its second alert in flight", rs)
	}
	if ours := markDown(ss, "bb"); !ours[0] {
		t.Error("markDown said another sweep took a device a frame overtook")
	}
	if st, aid := hget("state"), hget("aid"); st != "online" || aid != "" {
		t.Errorf("state, aid = %q, %q after a sweep the frame overtook finished, want online and no alert", st, aid)
	}
	if again := seen(f2); len(again) != 1 || again[0].back != rs[0].back {
		t.Errorf("redelivered frame gave %v, want the unannounced reconnect again", again)
	}
	if stale := seen(f1); len(stale) != 0 {
		t.Errorf("an older frame gave %v", stale)
	}
	if err := d.done(t.Context(), rs); err != nil {
		t.Fatal(err)
	}
	if again := seen(f2); len(again) != 0 {
		t.Errorf("redelivered frame gave %v after the reconnect was announced", again)
	}

	// Silent again: one alert, then a frame clears that one alone.
	time.Sleep(1200 * time.Millisecond)
	ss = take()
	if len(ss) != 1 || ss[0].down || ss[0].alerts != 0 || !ss[0].seen.Equal(f2.GetIngestedAt().AsTime()) {
		t.Fatalf("took %+v, want a new silence since f2", ss)
	}
	markDown(ss, "cc")
	rs = seen(newFrame())
	if len(rs) != 1 || rs[0].published != "cc" || rs[0].inflight != -1 || !rs[0].silentSince.Equal(f2.GetIngestedAt().AsTime()) {
		t.Errorf("reconnects = %+v, want the silence since f2 with cc published", rs)
	}
	if ttl := s.rdb.PTTL(t.Context(), deviceKey(dev)).Val(); ttl <= deviceForget-time.Minute || ttl > deviceForget {
		t.Errorf("device key TTL = %v, want about %v", ttl, deviceForget)
	}

	if err := d.done(t.Context(), rs); err != nil {
		t.Fatal(err)
	}

	// Silent again; a frame while its first alert is in flight names that
	// one alone.
	time.Sleep(1200 * time.Millisecond)
	ss = take()
	if len(ss) != 1 || ss[0].down || ss[0].alerts != 0 {
		t.Fatalf("took %+v, want a new silence", ss)
	}
	silentSince := ss[0].seen
	rs = seen(newFrame())
	if len(rs) != 1 || rs[0].published != "" || rs[0].inflight != 0 || !rs[0].silentSince.Equal(silentSince) {
		t.Errorf("reconnects = %+v, want the silence with its first alert in flight", rs)
	}
	markDown(ss, "dd")
	if st, aid := hget("state"), hget("aid"); st != "online" || aid != "" {
		t.Errorf("state, aid = %q, %q after a sweep the frame overtook finished, want online and no alert", st, aid)
	}
	if err := d.done(t.Context(), rs); err != nil {
		t.Fatal(err)
	}

	// A sweep that outlasts the takeover time loses the device to the sweep
	// that takes it again, which marks it.
	time.Sleep(1200 * time.Millisecond)
	slow := take()
	time.Sleep(takeOver + 200*time.Millisecond)
	ss = take()
	if len(slow) != 1 || len(ss) != 1 || ss[0].down || !ss[0].taken.After(slow[0].taken) {
		t.Fatalf("took %+v, then %+v after the takeover time; want the device both times", slow, ss)
	}
	if ours := markDown(slow, "ee"); ours[0] {
		t.Error("the slow sweep marked a device another sweep had taken again")
	}
	if st := hget("state"); st != "online" {
		t.Errorf("state = %q after the slow sweep finished, want online", st)
	}
	if ours := markDown(ss, "ee"); !ours[0] {
		t.Error("the sweep holding the device didn't mark it")
	}
	if st, aid := hget("state"), hget("aid"); st != "down" || aid != "ee" {
		t.Errorf("state, aid = %q, %q, want down, ee", st, aid)
	}

	// State this build didn't write doesn't fail the device's frames: a
	// "seen" that isn't a number counts as none, and a reconnect that can't
	// be parsed is removed.
	s.rdb.HSet(t.Context(), deviceKey(dev), "seen", "soon")
	f3 := newFrame()
	if rs := seen(f3); len(rs) != 0 {
		t.Errorf("reconnects = %+v after a malformed seen, want none", rs)
	}
	s.rdb.HSet(t.Context(), deviceKey(dev), "back", patient+"|soon||")
	if rs := seen(f3); len(rs) != 0 || s.rdb.HExists(t.Context(), deviceKey(dev), "back").Val() {
		t.Errorf("reconnects = %+v from a malformed reconnect, want none and it removed", rs)
	}

	// A device whose state is malformed is dropped, not left to hold up the
	// rest.
	s.rdb.HSet(t.Context(), deviceKey(dev), "seen", "soon")
	time.Sleep(1200 * time.Millisecond)
	got, err := d.takeDue(t.Context(), 10, takeOver, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.silent) != 0 || len(got.dropped) != 1 || got.scanned != 1 ||
		s.rdb.Exists(t.Context(), deviceKey(dev)).Val() != 0 || s.rdb.ZScore(t.Context(), d.due, dev).Err() == nil {
		t.Errorf("took %+v from malformed state, want it dropped and deleted", got)
	}

	// A device whose state expired is dropped.
	seen(newFrame())
	s.rdb.Del(t.Context(), deviceKey(dev))
	time.Sleep(1200 * time.Millisecond)
	if ss := take(); len(ss) != 0 {
		t.Errorf("took %v with the device's state gone", ss)
	}
	if s.rdb.ZScore(t.Context(), d.due, dev).Err() == nil {
		t.Error("a device with no state was kept in the due set")
	}
}

// TestIntegrationForgetDevices checks workerstest.ForgetDevices, which the
// integration tests use so the devices they send as don't stay with the
// running workers, flagged disconnected and alerting for a day (#106): even
// a frame produced just as a test ends leaves no state behind.
func TestIntegrationForgetDevices(t *testing.T) {
	s := integrationStack(t)
	patient := s.testPatient(t)
	dev := fmt.Sprintf("it-forget-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	t.Run("send", func(t *testing.T) {
		workerstest.ForgetDevices(t, s.env, dev)
		f := liveFrame(patient, 1, 72)
		f.DeviceId = dev
		b, err := proto.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		s.produce(t, b)
	})
	// The workers record a frame within milliseconds, so state that
	// outlived the subtest's cleanup would be there by now.
	time.Sleep(2 * time.Second)
	if n, err := s.rdb.Exists(t.Context(), deviceKey(dev)).Result(); err != nil || n != 0 {
		t.Errorf("device state for %s after the test: %d keys, %v; want none", dev, n, err)
	}
	if _, err := s.rdb.ZScore(t.Context(), devicesKey, dev).Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("%s is still due for a sweep (%v); want it gone", dev, err)
	}
}

// TestIntegrationSilentDevicesAreFlagged is #13's acceptance test, against
// the workers container with its default 5 s timeout: devices that stop
// sending are flagged DISCONNECTED on the device-status topic, and get a
// disconnect alert, within 10 s of their last frame, every time; when they
// send again they're ONLINE and the alert clears.
func TestIntegrationSilentDevicesAreFlagged(t *testing.T) {
	s := integrationStack(t)
	const n = 3
	var devices, patients []string
	for range n {
		devices = append(devices, fmt.Sprintf("it-hb-%08x", rand.Uint32())) //nolint:gosec // not security-sensitive
		patients = append(patients, s.testPatient(t))
	}
	workerstest.ForgetDevices(t, s.env, devices...)
	topics := []string{DeviceStatusTopic, AlertsTopic, ClearsTopic}
	ends, err := kadm.NewClient(s.kafka).ListEndOffsets(t.Context(), topics...)
	if err != nil {
		t.Fatal(err)
	}
	from := map[string]map[int32]kgo.Offset{}
	ends.Each(func(o kadm.ListedOffset) {
		if from[o.Topic] == nil {
			from[o.Topic] = map[int32]kgo.Offset{}
		}
		from[o.Topic][o.Partition] = kgo.NewOffset().At(o.Offset)
	})
	cl, err := kgo.NewClient(append(slices.Clip(s.auth), kgo.SeedBrokers(s.brokers...), kgo.ConsumePartitions(from))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)

	type seenStatus struct {
		status *pulsesyncv1.DeviceStatus
		at     time.Time
	}
	statuses := map[string][]seenStatus{}
	alerts := map[string][]*pulsesyncv1.Alert{}
	clears := map[string][]*pulsesyncv1.AlertCleared{}
	isOurs := func(id string, ids []string) bool { return slices.Contains(ids, id) }
	// collect polls until done reports true or the deadline passes.
	collect := func(d time.Duration, done func() bool) {
		t.Helper()
		deadline := time.Now().Add(d)
		for !done() && time.Now().Before(deadline) {
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			fetches := cl.PollFetches(ctx)
			cancel()
			now := time.Now()
			fetches.EachRecord(func(r *kgo.Record) {
				switch r.Topic {
				case DeviceStatusTopic:
					var st pulsesyncv1.DeviceStatus
					if err := proto.Unmarshal(r.Value, &st); err != nil {
						t.Fatal(err)
					}
					if isOurs(st.GetDeviceId(), devices) {
						statuses[st.GetDeviceId()] = append(statuses[st.GetDeviceId()], seenStatus{&st, now})
					}
				case AlertsTopic:
					// Persist's tests, run in parallel, produce "not an alert".
					var a pulsesyncv1.Alert
					if proto.Unmarshal(r.Value, &a) != nil {
						return
					}
					if isOurs(a.GetPatientId(), patients) {
						alerts[a.GetPatientId()] = append(alerts[a.GetPatientId()], &a)
					}
				case ClearsTopic:
					var c pulsesyncv1.AlertCleared
					if err := proto.Unmarshal(r.Value, &c); err != nil {
						t.Fatal(err)
					}
					if isOurs(c.GetPatientId(), patients) {
						clears[c.GetPatientId()] = append(clears[c.GetPatientId()], &c)
					}
				}
			})
		}
	}
	send := func(seq uint32) time.Time {
		t.Helper()
		var last time.Time
		for i, dev := range devices {
			f := liveFrame(patients[i], seq, 72)
			f.DeviceId = dev
			s.produce(t, marshal(t, f))
			last = time.Now()
		}
		return last
	}

	// A few seconds of frames at 1 Hz, then silence.
	var lastSent time.Time
	for seq := range uint32(3) {
		lastSent = send(seq + 1)
		time.Sleep(time.Second)
	}
	collect(15*time.Second, func() bool { return len(statuses) == n && len(alerts) == n })
	for i, dev := range devices {
		got := statuses[dev]
		if len(got) == 0 {
			t.Errorf("device %d: no status within 15 s of falling silent", i)
			continue
		}
		st := got[0]
		if st.status.GetState() != pulsesyncv1.DeviceState_DEVICE_STATE_DISCONNECTED {
			t.Errorf("device %d: first status %v, want DISCONNECTED", i, st.status)
		}
		if delay := st.at.Sub(lastSent); delay > 10*time.Second {
			t.Errorf("device %d: flagged %v after its last frame, want within 10 s", i, delay)
		}
		if delay := st.status.GetDetectedAt().AsTime().Sub(st.status.GetLastSeenAt().AsTime()); delay < 5*time.Second || delay > 10*time.Second {
			t.Errorf("device %d: detected_at - last_seen_at = %v, want from the 5 s timeout to 10 s", i, delay)
		}
		as := alerts[patients[i]]
		if len(as) != 1 || as[0].GetMetric() != pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION ||
			as[0].GetSeverity() != pulsesyncv1.Severity_SEVERITY_WARNING || as[0].GetThreshold() != 5 {
			t.Errorf("device %d: alerts %v, want one 5 s device connection warning", i, as)
		}
	}
	if t.Failed() {
		return
	}

	send(10)
	collect(10*time.Second, func() bool {
		for i, dev := range devices {
			if len(statuses[dev]) < 2 || len(clears[patients[i]]) == 0 {
				return false
			}
		}
		return true
	})
	for i, dev := range devices {
		got := statuses[dev]
		if len(got) < 2 || got[len(got)-1].status.GetState() != pulsesyncv1.DeviceState_DEVICE_STATE_ONLINE {
			t.Errorf("device %d: statuses %v after sending again, want ONLINE last", i, got)
		}
		cs := clears[patients[i]]
		if len(cs) == 0 || cs[0].GetAlertId() != alerts[patients[i]][0].GetAlertId() {
			t.Errorf("device %d: clears %v, want its disconnect alert %s cleared", i, cs, alerts[patients[i]][0].GetAlertId())
		}
	}
}
