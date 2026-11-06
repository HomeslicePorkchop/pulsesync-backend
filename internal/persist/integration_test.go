package persist

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
)

// The integration tests run against the stack from `make up`: they produce
// records straight to the telemetry topic and check what the persist
// container stores. Run them with `make test-integration`; they're skipped
// otherwise.
type stack struct {
	brokers    []string
	kafka      *kgo.Client
	db         *pgxpool.Pool
	metricsURL string
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	brokers, metricsURL, envFile := os.Getenv("KAFKA_TEST_BROKERS"), os.Getenv("PERSIST_TEST_METRICS_URL"), os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{"KAFKA_TEST_BROKERS": brokers, "PERSIST_TEST_METRICS_URL": metricsURL, "INGEST_TEST_ENV_FILE": envFile} {
		if v == "" {
			t.Skipf("%s isn't set: these tests need the stack from `make up`; run `make test-integration`", name)
		}
	}
	env := readEnvFile(t, envFile)
	setting := func(k, def string) string {
		if v, ok := os.LookupEnv(k); ok {
			return v
		}
		if v := env[k]; v != "" {
			return v
		}
		return def
	}
	// Built from the settings, never printed: it carries the password.
	dsn := (&url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(setting("POSTGRES_USER", ""), setting("POSTGRES_PASSWORD", "")),
		Host:     "127.0.0.1:" + setting("POSTGRES_HOST_PORT", "5432"),
		Path:     setting("POSTGRES_DB", ""),
		RawQuery: "sslmode=disable",
	}).String()
	db, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	t.Cleanup(db.Close)
	kafka, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.DefaultProduceTopic(Topic))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kafka.Close)
	return stack{brokers: strings.Split(brokers, ","), kafka: kafka, db: db, metricsURL: metricsURL}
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

// rows waits until device has at least want rows (or 20 s pass) and returns
// how many it has.
func (s stack) rows(t *testing.T, device string, want int) int {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var n int
		if err := s.db.QueryRow(t.Context(), "SELECT count(*) FROM telemetry WHERE device_id = $1", device).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n >= want || time.Now().After(deadline) {
			return n
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// metric returns the value of one sample line from /metrics, or 0 if absent.
func (s stack) metric(t *testing.T, sample string) float64 {
	t.Helper()
	resp, err := http.Get(s.metricsURL + "/metrics") //nolint:gosec,noctx // test URL from the environment
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), sample+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
	}
	return 0
}

// testDevice returns a device ID no other test or simulator uses, and deletes
// its rows afterwards.
func (s stack) testDevice(t *testing.T) string {
	t.Helper()
	device := fmt.Sprintf("it-persist-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() {
		_, _ = s.db.Exec(context.Background(), "DELETE FROM telemetry WHERE device_id = $1", device)
	})
	return device
}

func TestIntegrationRedeliveredFramesAreStoredOnce(t *testing.T) {
	s := integrationStack(t)
	device := s.testDevice(t)
	f := frame()
	f.DeviceId = device
	f.SentAt, f.IngestedAt = timestamppb.Now(), timestamppb.Now()
	before := s.metric(t, "persist_rows_duplicate_total")

	// The same frame twice, as after a restart or rebalance.
	s.produce(t, marshal(t, f), marshal(t, f))
	if n := s.rows(t, device, 1); n != 1 {
		t.Fatalf("%d rows for the frame, want 1", n)
	}
	deadline := time.Now().Add(10 * time.Second)
	for s.metric(t, "persist_rows_duplicate_total") < before+1 && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
	}
	if after := s.metric(t, "persist_rows_duplicate_total"); after < before+1 {
		t.Errorf("persist_rows_duplicate_total went from %v to %v, want the redelivery counted", before, after)
	}
	// The redelivery has been processed (counted above), so count at once.
	if n := s.rows(t, device, 0); n != 1 {
		t.Errorf("%d rows after the redelivery, want still 1", n)
	}
}

func TestIntegrationInvalidRecordsDontBlockTheTopic(t *testing.T) {
	s := integrationStack(t)
	device := s.testDevice(t)
	const sample = `persist_records_invalid_total{reason="malformed"}`
	before := s.metric(t, sample)
	f := frame()
	f.DeviceId = device
	f.SentAt, f.IngestedAt = timestamppb.Now(), timestamppb.Now()

	s.produce(t, []byte("not a frame"), marshal(t, f))
	if n := s.rows(t, device, 1); n != 1 {
		t.Fatalf("%d rows for the frame after an invalid record, want 1", n)
	}
	if after := s.metric(t, sample); after < before+1 {
		t.Errorf("%s went from %v to %v, want the invalid record counted", sample, before, after)
	}
}

// TestIntegrationShutdownLeavesTheGroup runs the consumer loop against the real
// broker with Run's client options, cancels it, and checks that it stops and
// leaves its group promptly. Before the fix, closing the client hung forever
// after a cancelled poll, so every SIGTERM ended in SIGKILL.
func TestIntegrationShutdownLeavesTheGroup(t *testing.T) {
	s := integrationStack(t)
	group := fmt.Sprintf("it-persist-shutdown-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	cl, err := kafkagroup.NewClient(s.brokers, group, Topic, kgo.NewOffset().AtEnd(), kgo.NewOffset().AtStart())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = kadm.NewClient(s.kafka).DeleteGroup(context.Background(), group)
	})
	c := &consumer{kafka: cl, insert: insertWith(s.db), batchSize: 100, maxSkew: 5 * time.Minute,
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
