package failover

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// appTargets are the services compose runs two copies of (#138), each with
// its stop_grace_period in docker-compose.yml: how long stopping a copy may
// take. lb, the one load balancer in front of Kong, isn't among them: it's a
// single point of failure locally (infra/README.md).
var appTargets = []struct {
	service string
	grace   time.Duration
}{
	{"ingest", 30 * time.Second},
	{"persist", 30 * time.Second},
	{"workers", 45 * time.Second},
	{"alerts", 65 * time.Second},
	{"api", 15 * time.Second},
	{"kong", 10 * time.Second},
}

const (
	deviceStatusTopic = "device-status"
	// loadInterval is how often each load device sends a frame, as the
	// simulator's devices do.
	loadInterval = time.Second
	// stoppedFor is how long a copy stays stopped under load: longer than the
	// heartbeat timeout (5 s) plus a sweep, so a device whose frames stalled
	// would be flagged, and than it takes Kong to stop sending to a stopped
	// ingest or API (its DNS answers last up to about 10 s).
	stoppedFor = 20 * time.Second
	// healthyTimeout bounds the wait for a restarted copy's health check.
	healthyTimeout = 2 * time.Minute
	// rejoinSettle is how long a restarted copy gets to take work again
	// before the next service's copy is stopped: Kong re-resolves its
	// targets every 5 s with answers up to 10 s old, and lb checks every
	// second.
	rejoinSettle = 15 * time.Second
	// disconnectsTimeout bounds disconnects: reading the end offsets (10 s),
	// then the records up to them (30 s, plus a last 5 s poll).
	disconnectsTimeout = 45 * time.Second
)

// appBudget is the most one target's subtest takes: listing the containers,
// reading the topics' ends, the stop, the critical frame, the alert's waits
// (each with a last 10 s read), the time stopped, the restart and its health
// check (twice, if the cleanup has to; each check's last docker inspect may
// take a composeTimeout), the settling, and reading device-status. A subtest
// isn't started with less time left, as with nodeBudget.
func appBudget(grace time.Duration) time.Duration {
	const read = 10 * time.Second
	return composeTimeout + 2*read + grace + 30*time.Second + httpTimeout + 2*alertTimeout + read + stoppedFor +
		2*(composeTimeout+healthyTimeout+composeTimeout) + rejoinSettle + disconnectsTimeout
}

// TestFailoverAppCopyStopped stops one copy of each app service and of Kong
// in turn (#138), as `docker stop` does, under load: a device on each of
// telemetry's partitions sends a frame every second, through lb, the whole
// time. With a copy stopped, every frame must be accepted, a critical frame
// sent at once must raise an alert that the alert service consumes, and no
// load device may be flagged disconnected. Then it restarts the copy.
func TestFailoverAppCopyStopped(t *testing.T) {
	s := failoverStack(t, len(appTargets))
	statusStart := s.endOffsets(t, deviceStatusTopic)
	load := s.startLoad(t, s.spread)
	// Disconnects each subtest reported, so the whole run's check below
	// reports only the others.
	reported := map[string]bool{}
	// The service whose subtest failed, which ends the run.
	var failed string
	// Every load device has sent before anything is stopped, so none starts
	// out silent.
	time.Sleep(3 * loadInterval)
	for i, target := range appTargets {
		if deadline, ok := t.Deadline(); ok && time.Until(deadline) < appBudget(target.grace) {
			t.Fatalf("%s left before the test's timeout, less than %s for %s: run with a longer -timeout",
				time.Until(deadline).Round(time.Second), appBudget(target.grace), target.service)
		}
		ok := t.Run(target.service, func(t *testing.T) {
			running := s.running(t, target.service)
			if len(running) < 2 {
				t.Fatalf("%d %s containers running, want at least 2: run `make up`", len(running), target.service)
			}
			c := running[0]
			// Run also if the test fails with the copy stopped, so the next
			// service isn't stopped alongside it. Starting a running container
			// does nothing.
			t.Cleanup(func() {
				s.docker(t, composeTimeout, "start", c.id)
				s.waitHealthy(t, c)
			})
			from := time.Now()
			statusFrom := s.endOffsets(t, deviceStatusTopic)
			alerts := s.alertsFromNow(t)
			s.docker(t, target.grace+30*time.Second, "stop", c.id)
			stopped := time.Now()

			// Sent as soon as the copy is gone, while the other copy is still
			// taking over its partitions or its share of the requests.
			critical := frame(s.critical[i])
			critical.Spo2Percent = proto.Float64(70)
			if code, reply := s.post(t, critical); code != http.StatusAccepted {
				t.Fatalf("with %s stopped, POST a critical frame: %d %q, want 202", c.name, code, reply)
			}
			s.waitConsumed(t, waitAlert(t, alerts, s.critical[i][1]))

			time.Sleep(time.Until(stopped.Add(stoppedFor)))
			s.docker(t, composeTimeout, "start", c.id)
			s.waitHealthy(t, c)
			time.Sleep(rejoinSettle)

			for _, f := range load.take(from, time.Now()) {
				t.Errorf("with %s stopped or restarting, a frame from %s at %s: %s, want 202",
					c.name, f.device, f.at.Format(time.TimeOnly), f.result)
			}
			for _, d := range s.disconnects(t, statusFrom, s.spread) {
				reported[disconnectKey(d)] = true
				t.Errorf("with %s stopped or restarting, device %s was flagged disconnected at %s, though it sent every second",
					c.name, d.GetDeviceId(), d.GetDetectedAt().AsTime().Local().Format(time.TimeOnly))
			}
		})
		if !ok {
			// The next service's results would be muddied by this failure.
			failed = target.service
			break
		}
	}
	// The whole run, for what fell outside every subtest's check: the
	// warm-up, the gaps between subtests, frames still in flight when a
	// subtest checked, and a failed subtest's, which stopped before its own.
	where := "outside any stop's check"
	if failed != "" {
		where += " (or while " + failed + "'s copy was stopped: its subtest failed before checking)"
	}
	load.stop()
	for _, f := range load.take(time.Time{}, time.Now().Add(time.Hour)) {
		t.Errorf("a frame from %s at %s, %s: %s, want 202", f.device, f.at.Format(time.TimeOnly), where, f.result)
	}
	for _, d := range s.disconnects(t, statusStart, s.spread) {
		if !reported[disconnectKey(d)] {
			t.Errorf("device %s was flagged disconnected at %s, %s, though it sent every second",
				d.GetDeviceId(), d.GetDetectedAt().AsTime().Local().Format(time.TimeOnly), where)
		}
	}
	if n := load.sent(); n == 0 {
		t.Error("the load sent no frames")
	}
}

// disconnectKey identifies a DISCONNECTED status, to report each once.
func disconnectKey(d *pulsesyncv1.DeviceStatus) string {
	return d.GetDeviceId() + "@" + d.GetDetectedAt().AsTime().String()
}

// container is one of a service's containers.
type container struct{ id, name string }

// running returns the service's running containers, sorted by name.
func (s *stack) running(t *testing.T, service string) []container {
	t.Helper()
	var cs []container
	for _, line := range strings.Split(strings.TrimSpace(s.compose(t, "ps", "--status", "running", "--format", "{{.ID}} {{.Name}}", service)), "\n") {
		if id, name, ok := strings.Cut(line, " "); ok {
			cs = append(cs, container{id: id, name: name})
		}
	}
	slices.SortFunc(cs, func(a, b container) int { return strings.Compare(a.name, b.name) })
	return cs
}

// docker runs `docker args...` and returns its output, failing the test if
// it fails or takes longer than timeout.
func (s *stack) docker(t *testing.T, timeout time.Duration, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput() //nolint:gosec // fixed command
	if err != nil {
		t.Fatalf("docker %s: %v; output:\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// waitHealthy waits until c's health check passes, and fails the test if it
// doesn't within healthyTimeout.
func (s *stack) waitHealthy(t *testing.T, c container) {
	t.Helper()
	deadline := time.Now().Add(healthyTimeout)
	var status string
	for time.Now().Before(deadline) {
		status = strings.TrimSpace(s.docker(t, composeTimeout, "inspect", "--format", "{{if .State.Health}}{{.State.Health.Status}}{{end}}", c.id))
		if status == "healthy" {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("%s isn't healthy %s after starting; last status %q", c.name, healthyTimeout, status)
}

// endOffsets returns topic's end offsets, by partition.
func (s *stack) endOffsets(t *testing.T, topic string) map[int32]int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ends, err := s.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	out := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out
}

// disconnects returns the DISCONNECTED device statuses published for any of
// devices since from (end offsets of device-status), up to its end now.
func (s *stack) disconnects(t *testing.T, from map[int32]int64, devices [][2]string) []*pulsesyncv1.DeviceStatus {
	t.Helper()
	to := s.endOffsets(t, deviceStatusTopic)
	want := map[string]bool{}
	for _, d := range devices {
		want[d[0]] = true
	}
	start := map[string]map[int32]kgo.Offset{deviceStatusTopic: {}}
	left := map[int32]int64{}
	for p, end := range to {
		if end > from[p] {
			start[deviceStatusTopic][p] = kgo.NewOffset().At(from[p])
			left[p] = end
		}
	}
	if len(left) == 0 {
		return nil
	}
	cl, err := kgo.NewClient(append(slices.Clip(s.auth), kgo.SeedBrokers(s.brokers...), kgo.ConsumePartitions(start))...)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	var found []*pulsesyncv1.DeviceStatus
	deadline := time.Now().Add(30 * time.Second)
	for len(left) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("read %s up to its end offsets %v: still missing %v after 30 s", deviceStatusTopic, to, left)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		fetches := cl.PollFetches(ctx)
		cancel()
		fetches.EachRecord(func(r *kgo.Record) {
			if r.Offset+1 >= left[r.Partition] {
				delete(left, r.Partition)
			}
			if r.Offset >= to[r.Partition] {
				return
			}
			var st pulsesyncv1.DeviceStatus
			if proto.Unmarshal(r.Value, &st) == nil && want[st.GetDeviceId()] &&
				st.GetState() == pulsesyncv1.DeviceState_DEVICE_STATE_DISCONNECTED {
				found = append(found, &st)
			}
		})
	}
	return found
}

// loadFailure is a load frame that wasn't accepted.
type loadFailure struct {
	at       time.Time
	device   string
	result   string
	reported bool
}

// load sends a frame from each of its devices every loadInterval until
// stopped, and records each one not accepted.
type load struct {
	mu    sync.Mutex
	fails []loadFailure
	count int
	// stop cancels the load and waits for its last frames' answers.
	stop func()
}

// startLoad starts the load from devices, each in its own goroutine, over
// kept-alive connections, as the simulator's devices send.
func (s *stack) startLoad(t *testing.T, devices [][2]string) *load {
	t.Helper()
	l := &load{}
	ctx, cancel := context.WithCancel(context.Background())
	client := &http.Client{
		Timeout:   httpTimeout,
		Transport: &http.Transport{MaxIdleConnsPerHost: len(devices)},
	}
	var wg sync.WaitGroup
	for _, d := range devices {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tick := time.NewTicker(loadInterval)
			defer tick.Stop()
			seq := rand.Uint32() //nolint:gosec // not security-sensitive
			for {
				f := frame(d)
				f.Seq = seq
				seq++
				at := time.Now()
				code, reply, err := s.postCtx(ctx, client, f)
				if ctx.Err() != nil {
					return
				}
				l.record(at, d[0], code, reply, err)
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
			}
		}()
	}
	var once sync.Once
	l.stop = func() {
		once.Do(func() {
			cancel()
			wg.Wait()
			client.CloseIdleConnections()
		})
	}
	t.Cleanup(l.stop)
	return l
}

func (l *load) record(at time.Time, device string, code int, reply string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.count++
	switch {
	case err != nil:
		l.fails = append(l.fails, loadFailure{at: at, device: device, result: err.Error()})
	case code != http.StatusAccepted:
		l.fails = append(l.fails, loadFailure{at: at, device: device, result: fmt.Sprintf("%d %q", code, reply)})
	}
}

// take returns the frames sent from from to to that weren't accepted and
// haven't been returned before, and marks them returned.
func (l *load) take(from, to time.Time) []loadFailure {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []loadFailure
	for i := range l.fails {
		f := &l.fails[i]
		if !f.reported && !f.at.Before(from) && f.at.Before(to) {
			f.reported = true
			out = append(out, *f)
		}
	}
	return out
}

// sent returns how many frames the load has sent.
func (l *load) sent() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count
}
