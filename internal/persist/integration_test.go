package persist

import (
	"context"
	"encoding/json"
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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/workers/workerstest"
)

// The integration tests run against the stack from `make up`: they produce
// records straight to the telemetry topic and check what the persist
// container stores. Run them with `make test-integration`; they're skipped
// otherwise. Persist's metrics are read through Prometheus, which scrapes
// every instance: no metrics port is published, so persist can be scaled.
type stack struct {
	brokers []string
	// auth connects to Kafka as the integration tests' user.
	auth    []kgo.Opt
	kafka   *kgo.Client
	db      *pgxpool.Pool
	promURL string
	// env is infra/.env.
	env map[string]string
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	brokers, promURL, envFile := os.Getenv("KAFKA_TEST_BROKERS"), os.Getenv("PERSIST_TEST_PROMETHEUS_URL"), os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{"KAFKA_TEST_BROKERS": brokers, "PERSIST_TEST_PROMETHEUS_URL": promURL, "INGEST_TEST_ENV_FILE": envFile} {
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
	auth := kafkaauthtest.Tests(t, env)
	kafka, err := kgo.NewClient(append(auth, kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.DefaultProduceTopic(Topic))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kafka.Close)
	s := stack{brokers: strings.Split(brokers, ","), auth: auth, kafka: kafka, db: db, promURL: promURL, env: env}
	deadline := time.Now().Add(60 * time.Second)
	for {
		// Every instance Prometheus knows of answered its last scrape.
		up, ok, err := s.query(`min(up{job="persist"})`)
		if err == nil && ok && up == 1 {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("Prometheus at %s doesn't see persist up (got %v, %v): %v", s.promURL, up, ok, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// query runs an instant PromQL query that returns at most one series, and
// returns its value; ok is false if it returned none.
func (s stack) query(q string) (v float64, ok bool, err error) {
	resp, err := http.Get(s.promURL + "/api/v1/query?query=" + url.QueryEscape(q)) //nolint:gosec,noctx // test URL from the environment
	if err != nil {
		return 0, false, err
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
		return 0, false, err
	}
	switch len(body.Data.Result) {
	case 0:
		return 0, false, nil
	case 1:
	default:
		return 0, false, fmt.Errorf("%s returned %d series, want one", q, len(body.Data.Result))
	}
	str, _ := body.Data.Result[0].Value[1].(string)
	v, err = strconv.ParseFloat(str, 64)
	return v, err == nil, err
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

// metric returns sample, a PromQL selector, summed over the persist instances
// Prometheus scrapes (0 if absent), as of a scrape of each that started after
// the call: so it counts every record they handled before it. The instances
// must stay the same for the length of a test: one Prometheus hasn't found yet
// isn't counted, and one removed takes its counts with it.
func (s stack) metric(t *testing.T, sample string) float64 {
	t.Helper()
	// Prometheus's clock, which its scrape times are on, not this machine's
	// (Docker may run in a VM whose clock drifts).
	since, ok, err := s.query("vector(time())")
	if err != nil || !ok {
		t.Fatalf("no time from Prometheus (error: %v)", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		// The oldest of the instances' last scrapes.
		scraped, ok, err := s.query(`min(timestamp(up{job="persist"}))`)
		if err != nil {
			t.Fatal(err)
		}
		if ok && scraped > since {
			v, _, err := s.query("sum(" + sample + ")")
			if err != nil {
				t.Fatal(err)
			}
			return v
		}
		if time.Now().After(deadline) {
			t.Fatalf("Prometheus hasn't scraped every persist instance in 30 s")
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// testFrame returns a frame stamped now, from a device and patient no other
// test or simulator uses, and deletes its rows afterwards. The running
// workers get the frame too, so their heartbeat state for the device is
// removed as well (#106).
func (s stack) testFrame(t *testing.T) *pulsesyncv1.TelemetryFrame {
	t.Helper()
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	f := frame()
	f.DeviceId, f.PatientId = fmt.Sprintf("it-persist-%08x", n), fmt.Sprintf("it-persist-pat-%08x", n)
	f.SentAt, f.IngestedAt = timestamppb.Now(), timestamppb.Now()
	t.Cleanup(func() {
		_, _ = s.db.Exec(context.Background(), "DELETE FROM telemetry WHERE device_id = $1", f.GetDeviceId())
	})
	workerstest.ForgetDevices(t, s.env, f.GetDeviceId())
	return f
}

func TestIntegrationRedeliveredFramesAreStoredOnce(t *testing.T) {
	s := integrationStack(t)
	f := s.testFrame(t)
	device := f.GetDeviceId()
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
	f := s.testFrame(t)
	device := f.GetDeviceId()
	const sample = `persist_records_invalid_total{reason="malformed"}`
	before := s.metric(t, sample)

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
	cl, err := kafkagroup.NewClient(s.brokers, group, Topic, kgo.NewOffset().AtEnd(), kgo.NewOffset().AtStart(), func() {}, s.auth...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = kadm.NewClient(s.kafka).DeleteGroup(context.Background(), group)
	})
	c := &consumer[*batch]{kafka: cl, newBatch: func() *batch { return &batch{maxSkew: 5 * time.Minute} }, insert: insertWith(s.db),
		batchSize: 100, now: time.Now, m: newMetrics().telemetry, log: slog.New(slog.DiscardHandler)}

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

// testAlert returns an alert detected now, for a patient no other test or
// simulator uses, and deletes its rows afterwards: persist's, and the hops
// the running alert service records when it dispatches it to no one.
func (s stack) testAlert(t *testing.T) *pulsesyncv1.Alert {
	t.Helper()
	a := alert()
	a.AlertId = fmt.Sprintf("%016x%016x", rand.Uint64(), rand.Uint64()) //nolint:gosec // not security-sensitive
	a.PatientId = fmt.Sprintf("it-persist-pat-%08x", rand.Uint32())     //nolint:gosec // not security-sensitive
	a.Hops.SentAt, a.Hops.DetectedAt = timestamppb.New(time.Now().Add(-time.Second)), timestamppb.Now()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, "DELETE FROM alerts WHERE patient_id = $1", a.GetPatientId())
		_, _ = s.db.Exec(ctx, "DELETE FROM alert_hops WHERE alert_id = $1", a.GetAlertId())
	})
	return a
}

func (s stack) produceAlerts(t *testing.T, values ...[]byte) {
	t.Helper()
	for _, v := range values {
		if err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Topic: AlertsTopic, Key: []byte("it"), Value: v}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

// alertRows waits until patient has at least want alerts (or 20 s pass) and
// returns how many it has, and the first one's detected_at.
func (s stack) alertRows(t *testing.T, patient string, want int) (int, time.Time) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var n int
		var detected *time.Time
		if err := s.db.QueryRow(t.Context(), "SELECT count(*), min(detected_at) FROM alerts WHERE patient_id = $1", patient).Scan(&n, &detected); err != nil {
			t.Fatal(err)
		}
		if n >= want || time.Now().After(deadline) {
			if detected == nil {
				return n, time.Time{}
			}
			return n, *detected
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestIntegrationAlertsAreStoredOnce(t *testing.T) {
	s := integrationStack(t)
	a := s.testAlert(t)
	if s.env["LOG_HASH_KEY"] == "" {
		t.Skip("infra/.env has no LOG_HASH_KEY, so persist doesn't check alerts' signatures; run infra/init-env.sh")
	}
	const invalid = `persist_alert_records_invalid_total{reason="malformed"}`
	const unsigned = `persist_alert_records_invalid_total{reason="bad_signature"}`
	beforeDup, beforeInvalid, beforeUnsigned := s.metric(t, "persist_alert_rows_duplicate_total"), s.metric(t, invalid), s.metric(t, unsigned)

	// An invalid record and an unsigned alert first, then the alert,
	// redelivered, then republished by a retried detection, which stamps a
	// later detected_at.
	forged := proto.CloneOf(a)
	forged.AlertId = fmt.Sprintf("%016x%016x", rand.Uint64(), rand.Uint64()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() {
		_, _ = s.db.Exec(context.Background(), "DELETE FROM alert_hops WHERE alert_id = $1", forged.GetAlertId())
	})
	first := proto.CloneOf(a)
	retried := proto.CloneOf(a)
	retried.Hops.DetectedAt = timestamppb.New(time.Now().Add(time.Second))
	forgedValue, err := proto.Marshal(forged)
	if err != nil {
		t.Fatal(err)
	}
	s.produceAlerts(t, []byte("not an alert"), forgedValue, s.marshalAlert(t, first), s.marshalAlert(t, first), s.marshalAlert(t, retried))
	n, detected := s.alertRows(t, a.GetPatientId(), 1)
	if n != 1 {
		t.Fatalf("%d rows for the alert, want 1", n)
	}
	deadline := time.Now().Add(10 * time.Second)
	for s.metric(t, "persist_alert_rows_duplicate_total") < beforeDup+2 && time.Now().Before(deadline) {
		time.Sleep(200 * time.Millisecond)
	}
	if after := s.metric(t, "persist_alert_rows_duplicate_total"); after < beforeDup+2 {
		t.Errorf("persist_alert_rows_duplicate_total went from %v to %v, want both repeats counted", beforeDup, after)
	}
	// The repeats have been processed (counted above), so count at once.
	if n, detected2 := s.alertRows(t, a.GetPatientId(), 0); n != 1 || !detected2.Equal(detected) ||
		!detected.Equal(first.GetHops().GetDetectedAt().AsTime().Truncate(time.Microsecond)) {
		t.Errorf("%d rows detected at %v after the repeats, want 1 detected at the first delivery's %v", n, detected2, first.GetHops().GetDetectedAt().AsTime())
	}
	if after := s.metric(t, invalid); after < beforeInvalid+1 {
		t.Errorf("%s went from %v to %v, want the invalid record counted", invalid, beforeInvalid, after)
	}
	if after := s.metric(t, unsigned); after < beforeUnsigned+1 {
		t.Errorf("%s went from %v to %v, want the unsigned alert counted", unsigned, beforeUnsigned, after)
	}
}

// marshalAlert signs a as the workers do, with infra/.env's LOG_HASH_KEY,
// and marshals it.
func (s stack) marshalAlert(t *testing.T, a *pulsesyncv1.Alert) []byte {
	t.Helper()
	a = proto.CloneOf(a)
	alertsig.NewKey(config.Secret(s.env["LOG_HASH_KEY"])).Sign(a)
	b, err := proto.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
