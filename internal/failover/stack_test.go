package failover

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn/redisconntest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/stacktest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/workers/workerstest"
)

// The services' topics (infra/kafka/init.sh), each with a replica on every node.
var topics = []string{"telemetry", "alerts", "alert-clears", "device-status"}

const (
	telemetryTopic = "telemetry"
	alertsTopic    = "alerts"
	// alertsGroup is the alert service's consumer group (ALERTS_GROUP's default).
	alertsGroup = "alerts"
	// nodes is how many Kafka nodes compose runs, named kafka-1 to kafka-N
	// with node IDs 1 to N.
	nodes = 3
	// maxDevices is how many simulated devices are looked at to find one
	// on each of telemetry's partitions.
	maxDevices = 500
	// settleTimeout bounds the wait for a stopped node's partitions to get
	// new leaders: the controller fences it after the brokers' session
	// timeout (9 s by default), then moves leadership.
	settleTimeout = 45 * time.Second
	// probeTimeout bounds the wait, once the test sees new leaders, for
	// ingest to accept a frame on every telemetry partition, and then the
	// critical frame: each copy's producer learns of them only when a
	// produce fails (after up to 4 s), so a frame may still get 503.
	probeTimeout = 20 * time.Second
	// alertTimeout bounds the wait for the alert a critical frame raises,
	// and then for the alert service to commit past it.
	alertTimeout = 45 * time.Second
	// rejoinTimeout bounds the wait for a restarted node to start and catch
	// up on every partition, the internal topics' included.
	rejoinTimeout = 2 * time.Minute
	// composeTimeout bounds each `docker compose` call.
	composeTimeout = time.Minute
	// httpTimeout bounds each POST to ingest.
	httpTimeout = 10 * time.Second
	// nodeBudget is the most one node's subtest takes: its waits (the
	// probes twice: the partitions', then the critical frame's), the
	// cleanup's rejoin wait after a failed one, three compose calls, and a
	// POST per partition (12 by default; 24 allowed for), plus the critical
	// one and a last one past each probe's deadline. A subtest isn't
	// started with less time left, so its cleanup restarts the node rather
	// than the test binary's timeout (whose panic skips cleanups) leaving it
	// stopped.
	nodeBudget = settleTimeout + 2*probeTimeout + 2*alertTimeout + 2*rejoinTimeout + 3*composeTimeout + 27*httpTimeout
)

type stack struct {
	url         string
	brokers     []string
	env         map[string]string
	composeFile string
	http        *http.Client
	adm         *kadm.Client
	auth        []kgo.Opt
	// spread holds a simulated device, and its patient, for each of
	// telemetry's partitions, by partition.
	spread [][2]string
	// critical holds a simulated device and patient for each stopped
	// part's critical frame, each patient different, so an earlier one's
	// open condition doesn't suppress a later one's alert.
	critical [][2]string
}

// setting returns a setting the way compose resolves it: from the
// environment if set there, otherwise from infra/.env.
func (s *stack) setting(key string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return s.env[key]
}

// failoverStack returns the stack from `make up`, with a simulated device on
// each of telemetry's partitions and criticals more, each with a different
// patient, for critical frames.
func failoverStack(t *testing.T, criticals int) *stack {
	t.Helper()
	s := &stack{
		url:     os.Getenv("INGEST_TEST_URL"),
		brokers: strings.Split(os.Getenv("KAFKA_TEST_BROKERS"), ","),
		http:    &http.Client{Timeout: httpTimeout},
	}
	envFile, redisAddr := os.Getenv("INGEST_TEST_ENV_FILE"), os.Getenv("WORKERS_TEST_REDIS_ADDR")
	for name, v := range map[string]string{
		"INGEST_TEST_URL": s.url, "KAFKA_TEST_BROKERS": s.brokers[0], "INGEST_TEST_ENV_FILE": envFile, "WORKERS_TEST_REDIS_ADDR": redisAddr,
	} {
		if v == "" {
			t.Skipf("%s isn't set: this test needs the stack from `make up`; run `make test-failover`", name)
		}
	}
	if len(s.brokers) != nodes {
		t.Fatalf("KAFKA_TEST_BROKERS lists %d brokers, want all %d nodes", len(s.brokers), nodes)
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Fatal("docker isn't on PATH: this test stops and starts the Kafka nodes")
	}
	s.env = stacktest.ReadEnvFile(t, envFile)
	if s.setting("SIM_FLEET_API_KEY") == "" {
		t.Fatalf("%s has no SIM_FLEET_API_KEY; run `make up`", envFile)
	}
	// infra/.env is next to the compose file.
	s.composeFile = filepath.Join(filepath.Dir(envFile), "docker-compose.yml")
	// A run interrupted before its cleanup may have left a node stopped.
	s.compose(t, "start", "kafka-1", "kafka-2", "kafka-3")
	// Fails where KAFKA_TESTS_PASSWORD is empty, as it is on a shared
	// stack, which this test mustn't stop nodes of.
	s.auth = kafkaauthtest.Tests(t, s.env)
	cl, err := kgo.NewClient(append(slices.Clip(s.auth), kgo.SeedBrokers(s.brokers...))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	s.adm = kadm.NewClient(cl)
	s.pickDevices(t, criticals)

	// The critical frames open alert conditions in the workers' Redis, which
	// would suppress a rerun's alerts for a minute.
	// redisAddr lists both Redis servers; this finds the primary (#139).
	rdb := redisconntest.Primary(t, redisAddr, s.setting("REDIS_PASSWORD"))
	t.Cleanup(func() {
		ctx := context.Background()
		for _, c := range s.critical {
			// SCAN, as the services' Redis user can't run KEYS.
			it := rdb.Scan(ctx, 0, "alert:{"+c[1]+"}:*", 0).Iterator()
			keys := slices.Collect(it.Vals(ctx))
			if err := it.Err(); err != nil {
				t.Errorf("list patient %s's alert conditions: %v", c[1], err)
				continue
			}
			for _, k := range keys {
				_ = rdb.Del(ctx, k).Err()
				_ = rdb.ZRem(ctx, "alert-conditions", k).Err()
			}
		}
	})
	// The running workers track every device the frames come from (#106).
	// Registered after the conditions' cleanup, so that runs once they've
	// caught up.
	devices := make([]string, 0, len(s.spread)+len(s.critical))
	for _, d := range append(slices.Clip(s.spread), s.critical...) {
		devices = append(devices, d[0])
	}
	workerstest.ForgetDevices(t, s.env, devices...)
	return s
}

// pickDevices fills s.spread, and s.critical with n devices, from the
// simulated devices `make seed-sim` registered.
func (s *stack) pickDevices(t *testing.T, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	md, err := s.adm.Metadata(ctx, telemetryTopic)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	partitions := len(md.Topics[telemetryTopic].Partitions)
	if partitions == 0 {
		t.Fatalf("topic %s has no partitions: %v", telemetryTopic, md.Topics[telemetryTopic].Err)
	}
	// Built from the settings, never printed: it carries the password.
	dsn := (&url.URL{
		Scheme:   "postgres",
		User:     url.UserPassword(s.setting("POSTGRES_USER"), s.setting("POSTGRES_PASSWORD")),
		Host:     "127.0.0.1:" + stacktest.HostPort(s.env, "POSTGRES_HOST_PORT", "5432"),
		Path:     s.setting("POSTGRES_DB"),
		RawQuery: "sslmode=disable",
	}).String()
	db, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	defer func() { _ = db.Close(context.Background()) }()
	// From the last registered back, as simulators tend to use the first
	// ones. By length first: the numbers are zero-padded to 5 digits, not to
	// the same width.
	rows, err := db.Query(t.Context(), `SELECT id, patient_id FROM devices
		WHERE id LIKE 'sim-dev-%' AND patient_id IS NOT NULL
		ORDER BY length(id) DESC, id DESC LIMIT $1`, maxDevices)
	if err != nil {
		t.Fatalf("find simulated devices: %v", err)
	}
	all, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) ([2]string, error) {
		var d [2]string
		err := r.Scan(&d[0], &d[1])
		return d, err
	})
	if err != nil {
		t.Fatal(err)
	}
	// Ingest keys each frame by its device ID, and franz-go's default
	// partitioner places keyed records as this one does (murmur2, as Kafka's
	// own clients).
	place := kgo.StickyKeyPartitioner(nil).ForTopic(telemetryTopic)
	s.spread = make([][2]string, partitions)
	found, patients := 0, map[string]bool{}
	for _, d := range all {
		p := place.Partition(&kgo.Record{Key: []byte(d[0])}, partitions)
		if s.spread[p][0] == "" {
			s.spread[p] = d
			found++
		} else if len(s.critical) < n && !patients[d[1]] {
			s.critical = append(s.critical, d)
			patients[d[1]] = true
		}
	}
	if found < partitions || len(s.critical) < n {
		t.Fatalf("%d simulated devices cover %d of %s's %d partitions and leave %d of %d for critical frames; run `make up` with more SIM_DEVICES",
			len(all), found, telemetryTopic, partitions, len(s.critical), n)
	}
}

// compose runs `docker compose` on the stack's compose file and returns its
// output.
func (s *stack) compose(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), composeTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-f", s.composeFile}, args...)...) //nolint:gosec // fixed command
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker compose %s: %v; output:\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// post sends a frame through Kong with the fleet's API key and returns the
// status code and reply.
func (s *stack) post(t *testing.T, f *pulsesyncv1.TelemetryFrame) (int, string) {
	t.Helper()
	code, reply, err := s.postCtx(t.Context(), s.http, f)
	if err != nil {
		return 0, err.Error()
	}
	return code, reply
}

// postCtx is post for code that can't call t's methods, such as a
// goroutine's: it returns an error instead, and sends through client.
func (s *stack) postCtx(ctx context.Context, client *http.Client, f *pulsesyncv1.TelemetryFrame) (int, string, error) {
	b, err := proto.Marshal(f)
	if err != nil {
		return 0, "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url+"/v1/telemetry", bytes.NewReader(b))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("apikey", s.setting("SIM_FLEET_API_KEY"))
	resp, err := client.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	var reply bytes.Buffer
	_, _ = reply.ReadFrom(resp.Body)
	return resp.StatusCode, strings.TrimSpace(reply.String()), nil
}

// frame is a normal frame from device d (device, patient), sent now, with a
// random seq so no earlier frame matches it.
func frame(d [2]string) *pulsesyncv1.TelemetryFrame {
	return &pulsesyncv1.TelemetryFrame{
		DeviceId: d[0], PatientId: d[1],
		Seq:                rand.Uint32(), //nolint:gosec // not security-sensitive
		HeartRateBpm:       proto.Float64(72),
		Spo2Percent:        proto.Float64(98),
		TemperatureCelsius: proto.Float64(36.8),
		SentAt:             timestamppb.Now(),
	}
}

// alertsFromNow returns a client reading the alerts topic from its current end.
func (s *stack) alertsFromNow(t *testing.T) *kgo.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ends, err := s.adm.ListEndOffsets(ctx, alertsTopic)
	if err != nil {
		t.Fatal(err)
	}
	from := map[string]map[int32]kgo.Offset{alertsTopic: {}}
	ends.Each(func(o kadm.ListedOffset) { from[alertsTopic][o.Partition] = kgo.NewOffset().At(o.Offset) })
	cl, err := kgo.NewClient(append(slices.Clip(s.auth), kgo.SeedBrokers(s.brokers...), kgo.ConsumePartitions(from))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// waitAlert waits for an alert for patient that isn't a disconnect, and
// returns its record; it fails the test if none comes within alertTimeout.
func waitAlert(t *testing.T, cl *kgo.Client, patient string) *kgo.Record {
	t.Helper()
	deadline := time.Now().Add(alertTimeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithDeadline(t.Context(), deadline)
		fetches := cl.PollFetches(ctx)
		cancel()
		var found *kgo.Record
		fetches.EachRecord(func(r *kgo.Record) {
			var a pulsesyncv1.Alert
			if found == nil && proto.Unmarshal(r.Value, &a) == nil && a.GetPatientId() == patient &&
				a.GetMetric() != pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION {
				found = r
			}
		})
		if found != nil {
			return found
		}
	}
	t.Fatalf("no alert for patient %s within %s of its critical frame", patient, alertTimeout)
	return nil
}

// waitConsumed waits until the alert service's group has committed past r,
// which it does once it has handled the alert, and fails the test if it
// doesn't within alertTimeout.
func (s *stack) waitConsumed(t *testing.T, r *kgo.Record) {
	t.Helper()
	deadline := time.Now().Add(alertTimeout)
	var last string
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		offsets, err := s.adm.FetchOffsets(ctx, alertsGroup)
		cancel()
		if err == nil {
			o, ok := offsets.Lookup(r.Topic, r.Partition)
			if ok && o.Err == nil && o.At > r.Offset {
				return
			}
			last = fmt.Sprintf("committed %+v", o)
		} else {
			last = err.Error()
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("the alert service's group %s didn't commit past %s/%d@%d within %s; last seen %s",
		alertsGroup, r.Topic, r.Partition, r.Offset, alertTimeout, last)
}
