package dbfailover

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/promtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/stacktest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/workers/workerstest"
)

// nodes are compose's TimescaleDB nodes, either of which may be the primary.
var nodes = []string{"timescaledb-1", "timescaledb-2"}

// services are the PulseSync services, none of which may restart for the
// failover: they must reach the new primary on their own.
var services = []string{"ingest", "persist", "workers", "alerts", "api"}

const (
	// writeTimeout bounds the wait for a write to commit once the primary is
	// stopped: Patroni's ttl (20 s), for its leader key to expire, plus
	// loop_wait (5 s), for the standby to notice and promote, with margin.
	writeTimeout = time.Minute
	// loadBefore and loadAfter are how long frames are sent before the kill
	// and after writes work again.
	loadBefore = 2 * time.Second
	loadAfter  = 5 * time.Second
	// frameEvery is how often the load sends a frame.
	frameEvery = 50 * time.Millisecond
	// storeTimeout bounds the wait for persist to store every frame ingest
	// accepted; it retries the inserts that failed while there was no
	// primary.
	storeTimeout = 90 * time.Second
	// notifyTimeout bounds the wait for a threshold change to reach the
	// workers, whose LISTEN connection reconnects with a backoff of at most
	// 5 s, once it has noticed the primary is gone: at once if it was
	// killed, within 20 s (a 15 s quiet spell and a 5 s ping) if frozen.
	notifyTimeout = time.Minute
	// scrapeWait is Prometheus's scrape interval (5 s), with a margin.
	scrapeWait = 6 * time.Second
	// healthyTimeout bounds the wait for a primary and a streaming
	// synchronous standby, at the start and once the old primary is
	// started again (it may need a pg_rewind).
	healthyTimeout = 2 * time.Minute
	// commandTimeout bounds each docker call.
	commandTimeout = time.Minute
	// httpTimeout bounds each POST to ingest.
	httpTimeout = 5 * time.Second
)

type stack struct {
	url, promURL, composeFile, dsn string
	env                            map[string]string
	http                           *http.Client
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
		promURL: os.Getenv("TEST_PROMETHEUS_URL"),
		http:    &http.Client{Timeout: httpTimeout},
	}
	envFile := os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{
		"INGEST_TEST_URL": s.url, "TEST_PROMETHEUS_URL": s.promURL, "INGEST_TEST_ENV_FILE": envFile,
		"KAFKA_TEST_BROKERS": os.Getenv("KAFKA_TEST_BROKERS"), "WORKERS_TEST_REDIS_ADDR": os.Getenv("WORKERS_TEST_REDIS_ADDR"),
	} {
		if v == "" {
			t.Skipf("%s isn't set: this test needs the stack from `make up`; run `make test-db-failover`", name)
		}
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Fatal("docker isn't on PATH: this test stops and starts the TimescaleDB nodes")
	}
	s.env = stacktest.ReadEnvFile(t, envFile)
	if s.setting("SIM_FLEET_API_KEY") == "" {
		t.Fatalf("%s has no SIM_FLEET_API_KEY; run `make up`", envFile)
	}
	stacktest.RequirePostgresCA(t)
	// Never printed: it carries the password.
	s.dsn = stacktest.PostgresDSN(s.env, s.setting("POSTGRES_USER"), s.setting("POSTGRES_PASSWORD"), s.setting("POSTGRES_DB"))
	// infra/.env is next to the compose file.
	s.composeFile = filepath.Join(filepath.Dir(envFile), "docker-compose.yml")
	return s
}

// docker runs docker with args and returns its output, failing the test if
// it fails.
func docker(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput() //nolint:gosec // fixed command
	if err != nil {
		t.Fatalf("docker %s: %v; output:\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

func (s *stack) compose(t *testing.T, args ...string) string {
	t.Helper()
	return docker(t, append([]string{"compose", "-f", s.composeFile}, args...)...)
}

// resumeAll unpauses whichever of nodes are paused, and starts any that are
// stopped. Unpausing a node that isn't paused is an error, so only paused
// ones are.
func (s *stack) resumeAll(t *testing.T, nodes ...string) {
	t.Helper()
	paused := strings.Fields(s.compose(t, append([]string{"ps", "--status", "paused", "--format", "{{.Service}}"}, nodes...)...))
	if len(paused) > 0 {
		s.compose(t, append([]string{"unpause"}, paused...)...)
	}
	s.compose(t, append([]string{"start"}, nodes...)...)
}

// member is a member of the cluster as Patroni's REST API reports it.
type member struct {
	Name  string `json:"name"`
	Role  string `json:"role"`
	State string `json:"state"`
}

// patroniGet returns what Patroni's REST API on node answers to GET path. It
// listens only on the dbctl network, at the address PATRONI_RESTAPI_LISTEN
// gives in node's container.
func (s *stack) patroniGet(node, path string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "compose", "-f", s.composeFile, //nolint:gosec // fixed command
		"exec", "-T", "-e", "PATRONI_PATH="+path, node,
		"sh", "-c", `curl -fsS "http://$PATRONI_RESTAPI_LISTEN$PATRONI_PATH"`).Output()
	return out, withStderr(err)
}

// withStderr adds a failed command's stderr to its error, which otherwise
// says only "exit status 1".
func withStderr(err error) error {
	var ee *exec.ExitError
	if errors.As(err, &ee) && len(ee.Stderr) > 0 {
		return fmt.Errorf("%w: %s", err, strings.TrimSpace(string(ee.Stderr)))
	}
	return err
}

// cluster asks Patroni on node for the cluster's members, as etcd has them.
func (s *stack) cluster(node string) ([]member, error) {
	out, err := s.patroniGet(node, "/cluster")
	if err != nil {
		return nil, err
	}
	var c struct {
		Members []member `json:"members"`
	}
	if err := json.Unmarshal(out, &c); err != nil {
		return nil, fmt.Errorf("%w: %s", err, out)
	}
	return c.Members, nil
}

// waitHealthy waits until one node is the running leader and the other a
// streaming synchronous standby, and returns which is which. It fails the
// test if that doesn't happen within healthyTimeout.
func (s *stack) waitHealthy(t *testing.T) (primary, standby string) {
	t.Helper()
	deadline := time.Now().Add(healthyTimeout)
	var last string
	for {
		for _, node := range nodes {
			members, err := s.cluster(node)
			if err != nil {
				last = fmt.Sprintf("asking %s: %v", node, err)
				continue
			}
			last = fmt.Sprintf("%+v", members)
			primary, standby = "", ""
			for _, m := range members {
				switch {
				case m.Role == "leader" && m.State == "running":
					primary = m.Name
				case m.Role == "sync_standby" && m.State == "streaming":
					standby = m.Name
				}
			}
			if len(members) == len(nodes) && primary != "" && standby != "" {
				return primary, standby
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no running primary with a streaming synchronous standby within %s; last seen %s", healthyTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// containers returns each service container's restart count and start time,
// by container ID.
func (s *stack) containers(t *testing.T) map[string]string {
	t.Helper()
	ids := strings.Fields(s.compose(t, append([]string{"ps", "-q"}, services...)...))
	if len(ids) < len(services) {
		t.Fatalf("found %d containers for the services %v; run `make up`", len(ids), services)
	}
	got := map[string]string{}
	out := docker(t, append([]string{"inspect", "-f", "{{.Id}} {{.Name}} restarts={{.RestartCount}} started={{.State.StartedAt}}"}, ids...)...)
	for line := range strings.Lines(out) {
		id, rest, _ := strings.Cut(strings.TrimSpace(line), " ")
		got[id] = rest
	}
	return got
}

// pickDevice returns a simulated device `make seed-sim` registered, and its
// patient: the last, as simulators tend to use the first ones.
func (s *stack) pickDevice(t *testing.T) [2]string {
	t.Helper()
	db, err := pgx.Connect(t.Context(), s.dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	defer func() { _ = db.Close(context.Background()) }()
	var d [2]string
	err = db.QueryRow(t.Context(), `SELECT id, patient_id FROM devices
		WHERE patient_id IS NOT NULL ORDER BY length(id) DESC, id DESC LIMIT 1`).Scan(&d[0], &d[1])
	if err != nil {
		t.Fatalf("no registered device with a patient (run `make up`): %v", err)
	}
	return d
}

// loadResult is what load sent: the seqs of the frames ingest accepted, and
// how many it didn't.
type loadResult struct {
	accepted []int64
	refused  int
	lastErr  string
}

// load sends device's frames to ingest every frameEvery until ctx is done,
// with seqs from base up, so none matches an earlier run's.
func (s *stack) load(ctx context.Context, device [2]string, base uint32) loadResult {
	var res loadResult
	tick := time.NewTicker(frameEvery)
	defer tick.Stop()
	for seq := base; ; seq++ {
		select {
		case <-ctx.Done():
			return res
		case <-tick.C:
		}
		code, err := s.post(ctx, &pulsesyncv1.TelemetryFrame{
			DeviceId: device[0], PatientId: device[1], Seq: seq,
			HeartRateBpm:       proto.Float64(72),
			Spo2Percent:        proto.Float64(98),
			TemperatureCelsius: proto.Float64(36.8),
			SentAt:             timestamppb.Now(),
		})
		switch {
		case ctx.Err() != nil:
			return res
		case code == http.StatusAccepted:
			res.accepted = append(res.accepted, int64(seq))
		default:
			res.refused++
			res.lastErr = fmt.Sprintf("%d %v", code, err)
		}
	}
}

// post sends a frame through Kong with the fleet's API key and returns the
// status code.
func (s *stack) post(ctx context.Context, f *pulsesyncv1.TelemetryFrame) (int, error) {
	b, err := proto.Marshal(f)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url+"/v1/telemetry", bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("apikey", s.setting("SIM_FLEET_API_KEY"))
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// waitWritable waits until a write commits on the primary, whichever node
// it is, and returns how long after killed (when the primary was stopped)
// that was. It fails the test if
// none does within writeTimeout.
func (s *stack) waitWritable(t *testing.T, killed time.Time) time.Duration {
	t.Helper()
	var last error
	for time.Since(killed) < writeTimeout {
		// Long enough to give up on a frozen node (connect_timeout, 5 s) and
		// try the other.
		last = s.write(t, 12*time.Second)
		if last == nil {
			return time.Since(killed)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("no write committed within %s of stopping the primary; last error: %v", writeTimeout, last)
	return 0
}

// write commits a write on the primary, whichever node it is, within
// timeout. It writes a WAL record and commits it, as an insert would: only a
// primary can, and the commit waits for the synchronous standby if one is
// set. (txid_current() alone writes no WAL, so its commit wouldn't wait.) The
// message touches no table.
func (s *stack) write(t *testing.T, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()
	db, err := pgx.Connect(ctx, s.dsn)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close(context.Background()) }()
	_, err = db.Exec(ctx, "SELECT pg_logical_emit_message(true, 'dbfailover', '')")
	return err
}

// waitStored waits until every frame of device with a seq in seqs is in the
// telemetry table, and fails the test if they aren't all within
// storeTimeout.
func (s *stack) waitStored(t *testing.T, device string, seqs []int64, since time.Time) {
	t.Helper()
	db, err := pgx.Connect(t.Context(), s.dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	defer func() { _ = db.Close(context.Background()) }()
	deadline := time.Now().Add(storeTimeout)
	for {
		rows, err := db.Query(t.Context(), `SELECT seq FROM telemetry
			WHERE device_id = $1 AND sent_at >= $2 AND seq = ANY($3)`, device, since, seqs)
		if err != nil {
			t.Fatal(err)
		}
		stored, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		if err != nil {
			t.Fatal(err)
		}
		have := make(map[int64]bool, len(stored))
		for _, seq := range stored {
			have[seq] = true
		}
		var missing []int64
		for _, seq := range seqs {
			if !have[seq] {
				missing = append(missing, seq)
			}
		}
		if len(missing) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of the %d frames ingest accepted aren't stored %s later, e.g. seqs %v", len(missing), len(seqs), storeTimeout, missing[:min(5, len(missing))])
		}
		time.Sleep(2 * time.Second)
	}
}

// waitNotified changes a threshold as the API does, announcing it on
// thresholds_changed in the same transaction, until the workers count a
// notification beyond before; it fails the test if they don't within
// notifyTimeout. One sent before their LISTEN connection is back is missed,
// so it's sent again each round. Every workers instance Prometheus scrapes,
// up or not, must count one beyond what it had at since (Prometheus's
// clock), as each has its own LISTEN connection to bring back; one that
// can't be scraped fails the check rather than dropping out of it.
func (s *stack) waitNotified(t *testing.T, since float64) {
	t.Helper()
	deadline := time.Now().Add(notifyTimeout)
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		err := func() error {
			db, err := pgx.Connect(ctx, s.dsn)
			if err != nil {
				return err
			}
			defer func() { _ = db.Close(context.Background()) }()
			return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
				// Touches the oldest rule without changing what it says.
				if _, err := tx.Exec(ctx, `UPDATE thresholds SET updated_at = now() WHERE id = (SELECT min(id) FROM thresholds)`); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, `SELECT pg_notify('thresholds_changed', '')`)
				return err
			})
		}()
		cancel()
		if err != nil {
			t.Fatalf("changing a threshold after the failover failed: %v", err)
		}
		at := strconv.FormatFloat(since, 'f', 3, 64)
		notified, _, err := promtest.Query(t.Context(), s.promURL,
			`count(workers_thresholds_notified_total - workers_thresholds_notified_total @ `+at+` > 0)`)
		if err != nil {
			t.Fatal(err)
		}
		workers, _, err := promtest.Query(t.Context(), s.promURL, `count(up{job="workers"})`)
		if err != nil {
			t.Fatal(err)
		}
		if workers > 0 && notified == workers {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%v of the %v workers instances counted a threshold notification within %s of the failover", notified, workers, notifyTimeout)
		}
		time.Sleep(2 * time.Second)
	}
}

// TestFailoverPrimaryKilled kills the TimescaleDB primary, as a crash would,
// while ingest takes a frame every 50 ms, and checks that the standby is
// promoted, writes work again (logging how long that took), every frame
// ingest accepted is stored, a threshold change reaches the workers, and no
// service restarted; then starts the old primary and checks it rejoins as
// the synchronous standby (#140).
func TestFailoverPrimaryKilled(t *testing.T) {
	failover(t, "kill", "start")
}

// TestFailoverPrimaryFrozen checks the same with the primary frozen (docker
// pause) rather than killed: its connections stay open but nothing answers,
// as when it hangs or the network drops its packets, so the services and the
// workers' LISTEN connection must give up on it themselves; then unfreezes
// it, and checks it steps down and rejoins as the synchronous standby (#140).
func TestFailoverPrimaryFrozen(t *testing.T) {
	failover(t, "pause", "unpause")
}

// failover runs `docker compose stop` (kill or pause) on the primary under
// load, checks the cluster and the services come through, then runs
// `docker compose resume` on it (start or unpause) and waits for it to rejoin.
func failover(t *testing.T, stop, resume string) {
	s := failoverStack(t)
	// A run interrupted before its cleanup may have left a node stopped or
	// paused.
	s.resumeAll(t, nodes...)
	primary, standby := s.waitHealthy(t)
	t.Logf("primary %s, synchronous standby %s", primary, standby)

	device := s.pickDevice(t)
	// The running workers track the device; forget it once they've caught up.
	workerstest.ForgetDevices(t, s.env, device[0])
	before := s.containers(t)
	// The baseline for waitNotified, on Prometheus's clock (its scrapes carry
	// its times): a scrape interval from now, once every workers instance
	// has been scraped since, so a notification counted before now is in
	// the baseline, not taken for one after the failover. None is sent
	// until after it.
	now, _, err := promtest.Query(t.Context(), s.promURL, "vector(time())")
	if err != nil {
		t.Fatal(err)
	}
	notifiedSince := now + scrapeWait.Seconds()
	time.Sleep(scrapeWait)

	// Frames' sent_at is the device clock, this machine's. The load stops
	// when the test ends, failed or not, as its context is the test's.
	since := time.Now().Add(-time.Minute)
	ctx, stopLoad := context.WithCancel(t.Context())
	done := make(chan loadResult, 1)
	go func() { done <- s.load(ctx, device, rand.Uint32N(1<<31)) }() //nolint:gosec // not security-sensitive
	time.Sleep(loadBefore)

	// Registered before stopping it, which may fail after it took effect,
	// and run also if the test fails before it's resumed.
	t.Cleanup(func() { s.resumeAll(t, primary) })
	stopped := time.Now()
	s.compose(t, stop, primary)
	took := s.waitWritable(t, stopped)
	t.Logf("FAILOVER (%s): writes committed again %s after the primary was stopped", stop, took.Round(100*time.Millisecond))

	time.Sleep(loadAfter)
	stopLoad()
	res := <-done
	t.Logf("ingest accepted %d frames during the test and refused %d (last: %s)", len(res.accepted), res.refused, res.lastErr)
	if len(res.accepted) == 0 {
		t.Fatal("ingest accepted no frames")
	}

	members, err := s.cluster(standby)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(members, func(m member) bool { return m.Name == standby && m.Role == "leader" }) {
		t.Errorf("after the failover the cluster is %+v, want %s the leader", members, standby)
	}

	s.waitStored(t, device[0], res.accepted, since)
	s.waitNotified(t, notifiedSince)
	if after := s.containers(t); !maps.Equal(before, after) {
		t.Errorf("a service restarted or was replaced during the failover:\nbefore %v\nafter  %v", before, after)
	}

	s.compose(t, resume, primary)
	resumed := time.Now()
	newPrimary, newStandby := s.waitHealthy(t)
	t.Logf("%s rejoined as the synchronous standby %s after it was resumed", newStandby, time.Since(resumed).Round(time.Second))
	if newPrimary != standby {
		t.Errorf("after %s rejoined, the primary is %s, want %s", primary, newPrimary, standby)
	}
}

// etcdQuorumLost is how long etcd stays without a quorum in
// TestFailsafeEtcdQuorumLost: longer than Patroni's ttl (20 s), after which
// a primary without failsafe_mode would demote itself.
const etcdQuorumLost = 45 * time.Second

// TestFailsafeEtcdQuorumLost stops two of the three etcd nodes, so Patroni
// can't renew the primary's leader key, and checks the primary keeps taking
// writes, as failsafe_mode allows while it can reach the standby; then
// starts them again and checks the cluster is as it was (#140).
func TestFailsafeEtcdQuorumLost(t *testing.T) {
	s := failoverStack(t)
	s.resumeAll(t, nodes...)
	primary, _ := s.waitHealthy(t)
	etcd := []string{"etcd-2", "etcd-3"}
	t.Cleanup(func() { s.compose(t, append([]string{"start"}, etcd...)...) })
	s.compose(t, append([]string{"stop"}, etcd...)...)
	time.Sleep(etcdQuorumLost)

	// Patroni's own state, not the cluster's (which comes from etcd, whose
	// remaining node still serves its stale copy, with the old leader).
	out, err := s.patroniGet(primary, "/patroni")
	if err != nil {
		t.Fatalf("asking %s for its state with etcd's quorum lost: %v", primary, err)
	}
	var state struct {
		Role     string `json:"role"`
		Failsafe bool   `json:"failsafe_mode_is_active"`
	}
	if err := json.Unmarshal(out, &state); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if state.Role != "primary" || !state.Failsafe {
		t.Errorf("with etcd's quorum lost, %s is %q with failsafe mode active %t; want primary, active", primary, state.Role, state.Failsafe)
	}
	// A write, which waits for the synchronous standby, commits.
	if err := s.write(t, 15*time.Second); err != nil {
		t.Errorf("with etcd's quorum lost, a write didn't commit within 15 s: %v", err)
	}

	s.compose(t, append([]string{"start"}, etcd...)...)
	if newPrimary, _ := s.waitHealthy(t); newPrimary != primary {
		t.Errorf("after etcd came back, the primary is %s, want %s", newPrimary, primary)
	}
}
