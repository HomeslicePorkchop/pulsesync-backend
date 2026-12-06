package kafkafailover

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
	// probeTimeout bounds the wait for ingest's first accepted frame once the
	// test sees new leaders: its producer learns of them only when a
	// produce fails, so a first frame may still get 503.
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
	// nodeBudget is the most one node's subtest takes: its waits, the
	// cleanup's rejoin wait after a failed one, three compose calls, and a
	// POST per partition (12 by default; 24 allowed for). A subtest isn't
	// started with less time left, so its cleanup restarts the node rather
	// than the test binary's timeout (whose panic skips cleanups) leaving it
	// stopped.
	nodeBudget = settleTimeout + probeTimeout + 2*alertTimeout + 2*rejoinTimeout + 3*composeTimeout + 25*httpTimeout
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
	// critical holds a simulated device and patient for each node's
	// critical frame, each patient different, so an earlier node's open
	// condition doesn't suppress a later one's alert.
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

func failoverStack(t *testing.T) *stack {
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
	s.pickDevices(t)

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

// pickDevices fills s.spread and s.critical from the simulated devices
// `make seed-sim` registered.
func (s *stack) pickDevices(t *testing.T) {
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
		} else if len(s.critical) < nodes && !patients[d[1]] {
			s.critical = append(s.critical, d)
			patients[d[1]] = true
		}
	}
	if found < partitions || len(s.critical) < nodes {
		t.Fatalf("%d simulated devices cover %d of %s's %d partitions and leave %d of %d for critical frames; run `make up` with more SIM_DEVICES",
			len(all), found, telemetryTopic, partitions, len(s.critical), nodes)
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

// adminScript lists, as admin, the partitions of every topic (the internal
// ones included, which the tests' user can't see) that have fewer in-sync
// replicas than replicas, or than min.insync.replicas. admin.properties reads
// admin's password as the nodes' healthcheck does.
const adminScript = `set -eu
if [ -n "${PULSESYNC_ADMIN_PASSWORD_FILE:-}" ]; then
	PULSESYNC_ADMIN_PASSWORD=$(cat "$PULSESYNC_ADMIN_PASSWORD_FILE")
	export PULSESYNC_ADMIN_PASSWORD
fi
for check in --under-replicated-partitions --under-min-isr-partitions; do
	/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9095,kafka-2:9095,kafka-3:9095 \
		--command-config /etc/kafka/pulsesync/admin.properties --describe "$check"
done
`

// waitFullyReplicated waits until no partition of any topic lacks an
// in-sync replica, asking through node's container, and fails the test if
// that doesn't happen within timeout.
func (s *stack) waitFullyReplicated(t *testing.T, node string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		cmd := exec.CommandContext(ctx, "docker", "compose", "-f", s.composeFile, //nolint:gosec // fixed command
			"exec", "-T", node, "sh", "-c", adminScript)
		// The tools list the partitions on stdout; warnings go to stderr,
		// which mustn't count as a partition.
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		out, err := cmd.Output()
		cancel()
		if err == nil && strings.TrimSpace(string(out)) == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("partitions still lack in-sync replicas after %s (err %v):\n%s\nstderr:\n%s", timeout, err, out, &stderr)
		}
		time.Sleep(2 * time.Second)
	}
}

// waitLeaders waits until every partition of the services' topics has a
// leader other than node id, and fails the test if that doesn't happen
// within settleTimeout.
func (s *stack) waitLeaders(t *testing.T, id int32) {
	t.Helper()
	deadline := time.Now().Add(settleTimeout)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		md, err := s.adm.Metadata(ctx, topics...)
		cancel()
		last := ""
		if err != nil {
			last = err.Error()
		}
		for _, topic := range topics {
			if last != "" {
				break
			}
			td, found := md.Topics[topic]
			if !found || td.Err != nil || len(td.Partitions) == 0 {
				last = fmt.Sprintf("topic %s: %v", topic, td.Err)
				break
			}
			for _, p := range td.Partitions.Sorted() {
				if p.Err != nil || p.Leader < 0 || p.Leader == id {
					last = fmt.Sprintf("%s/%d: leader %d, ISR %v, err %v", topic, p.Partition, p.Leader, p.ISR, p.Err)
					break
				}
			}
		}
		if last == "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %d's partitions didn't get other leaders within %s; last seen %s", id, settleTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// leads returns the telemetry partitions node id leads.
func (s *stack) leads(t *testing.T, id int32) []int32 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	md, err := s.adm.Metadata(ctx, telemetryTopic)
	if err != nil {
		t.Fatal(err)
	}
	var led []int32
	for _, p := range md.Topics[telemetryTopic].Partitions.Sorted() {
		if p.Leader == id {
			led = append(led, p.Partition)
		}
	}
	return led
}

// post sends a frame through Kong with the fleet's API key and returns the
// status code and reply.
func (s *stack) post(t *testing.T, f *pulsesyncv1.TelemetryFrame) (int, string) {
	t.Helper()
	b, err := proto.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.url+"/v1/telemetry", bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("apikey", s.setting("SIM_FLEET_API_KEY"))
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer func() { _ = resp.Body.Close() }()
	var reply bytes.Buffer
	_, _ = reply.ReadFrom(resp.Body)
	return resp.StatusCode, strings.TrimSpace(reply.String())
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
	ends, err := s.adm.ListEndOffsets(t.Context(), alertsTopic)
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

// TestFailoverKafkaNodeStopped kills each Kafka node in turn, as a crash
// would, and checks that once its partitions have new leaders, ingest
// accepts a frame on every telemetry partition, the ones it led included,
// and a critical frame still raises an alert, which the alert service
// consumes; then restarts it and checks every partition of every topic gets
// back all its in-sync replicas with no other step (#137).
func TestFailoverKafkaNodeStopped(t *testing.T) {
	s := failoverStack(t)
	s.waitFullyReplicated(t, "kafka-1", rejoinTimeout)
	for i := range nodes {
		id := int32(i + 1)
		name := fmt.Sprintf("kafka-%d", id)
		if deadline, ok := t.Deadline(); ok && time.Until(deadline) < nodeBudget {
			t.Fatalf("%s left before the test's timeout, less than %s for %s: run with a longer -timeout", time.Until(deadline).Round(time.Second), nodeBudget, name)
		}
		// Another node to ask through while this one is down.
		other := fmt.Sprintf("kafka-%d", id%nodes+1)
		ok := t.Run(name, func(t *testing.T) {
			led := s.leads(t, id)
			if len(led) == 0 {
				t.Logf("%s leads none of %s's partitions; checking the others still take frames", name, telemetryTopic)
			}
			// Registered before the kill, which may fail after it took
			// effect, and run also if the test fails before restarting the
			// node, so the next node isn't stopped alongside it. Starting a
			// running node does nothing. t.Context() is done by then, so
			// this waits with its own.
			t.Cleanup(func() {
				s.compose(t, "start", name)
				s.waitFullyReplicated(t, other, rejoinTimeout)
			})
			s.compose(t, "kill", name)

			s.waitLeaders(t, id)
			alerts := s.alertsFromNow(t)
			// Ingest's producer may still think the stopped node leads a
			// partition until a produce there fails, so the first frame may
			// get 503.
			probe := time.Now().Add(probeTimeout)
			for {
				code, reply := s.post(t, frame(s.spread[led0(led)]))
				if code == http.StatusAccepted {
					break
				}
				if time.Now().After(probe) {
					t.Fatalf("with %s stopped, ingest didn't accept a frame within %s: %d %q", name, probeTimeout, code, reply)
				}
				time.Sleep(500 * time.Millisecond)
			}
			// One frame on each telemetry partition, so every partition the
			// stopped node led takes writes from its new leader.
			for p, d := range s.spread {
				if code, reply := s.post(t, frame(d)); code != http.StatusAccepted {
					t.Errorf("with %s stopped, POST a frame on %s/%d (led by it: %t): %d %q, want 202",
						name, telemetryTopic, p, slices.Contains(led, int32(p)), code, reply)
				}
			}
			critical := frame(s.critical[i])
			critical.Spo2Percent = proto.Float64(70)
			if code, reply := s.post(t, critical); code != http.StatusAccepted {
				t.Fatalf("with %s stopped, POST a critical frame: %d %q, want 202", name, code, reply)
			}
			s.waitConsumed(t, waitAlert(t, alerts, s.critical[i][1]))

			s.compose(t, "start", name)
			s.waitFullyReplicated(t, other, rejoinTimeout)
		})
		if !ok {
			// The next node's results would only repeat this failure.
			break
		}
	}
}

// led0 returns the first partition in led, or 0 if there's none.
func led0(led []int32) int32 {
	if len(led) == 0 {
		return 0
	}
	return led[0]
}
