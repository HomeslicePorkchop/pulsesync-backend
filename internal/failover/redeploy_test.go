package failover

import (
	"context"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// redeployTargets are the services TestFailoverRedeploy replaces: the ones
// that take requests on the way in, through Kong, and Kong itself (#161).
// The consumers' copies are replaced the same way.
var redeployTargets = []string{"ingest", "api", "kong"}

const (
	// redeployHealthyTimeout is the script's REDEPLOY_HEALTHY_TIMEOUT here,
	// in seconds: a new copy turns healthy in about 10 s.
	redeployHealthyTimeout = 120
	// redeployTimeout bounds `infra/redeploy.sh` for the targets' six
	// copies: per copy, up to redeployHealthyTimeout for the new copy's
	// health check, the 15 s settle, and the old copy's stop (30 s at most),
	// 16.5 minutes in all, with room for the compose calls. A healthy run
	// takes about 3 minutes.
	redeployTimeout = 23 * time.Minute
	// upToDateTimeout bounds the second, unforced run, which replaces
	// nothing and takes seconds.
	upToDateTimeout = 2 * time.Minute
)

// TestFailoverRedeploy replaces every copy of ingest, the API and Kong with
// infra/redeploy.sh, one copy at a time, under the same load as
// TestFailoverAppCopyStopped: a device on each of telemetry's partitions
// sends a frame every second through lb. Every frame must be accepted and
// no load device may be flagged disconnected, as a service always has a copy
// running (#161).
func TestFailoverRedeploy(t *testing.T) {
	// Skips without the stack, before the timeout check, so a plain
	// `go test ./...` skips it.
	s := failoverStack(t, 0)
	if deadline, ok := t.Deadline(); ok && time.Until(deadline) < redeployTimeout+2*disconnectsTimeout+rejoinSettle {
		t.Fatalf("%s left before the test's timeout, less than the redeploy's %s: run with a longer -timeout",
			time.Until(deadline).Round(time.Second), redeployTimeout)
	}
	before := map[string][]string{}
	for _, svc := range redeployTargets {
		running := s.running(t, svc)
		if len(running) < 2 {
			t.Fatalf("%d %s containers running, want at least 2: run `make up`", len(running), svc)
		}
		for _, c := range running {
			before[svc] = append(before[svc], c.id)
		}
	}
	statusFrom := s.endOffsets(t, deviceStatusTopic)
	load := s.startLoad(t, s.spread)
	// Every load device has sent before anything is replaced.
	time.Sleep(3 * loadInterval)
	from := time.Now()

	out := redeploy(t, s, true, redeployTimeout)
	t.Logf("infra/redeploy.sh:\n%s", out)
	// Kong's and lb's view of the last new copy settles, as after a restart.
	time.Sleep(rejoinSettle)
	load.stop()

	for _, svc := range redeployTargets {
		running := s.running(t, svc)
		if len(running) != len(before[svc]) {
			t.Errorf("after the redeploy, %d %s containers running, want %d", len(running), svc, len(before[svc]))
		}
		for _, c := range running {
			if slices.Contains(before[svc], c.id) {
				t.Errorf("after the redeploy, %s (%s) is still the old copy", c.name, svc)
			}
		}
	}
	for _, f := range load.take(from, time.Now().Add(time.Hour)) {
		t.Errorf("during the redeploy, a frame from %s at %s: %s, want 202", f.device, f.at.Format(time.TimeOnly), f.result)
	}
	for _, f := range load.take(time.Time{}, from) {
		t.Errorf("before the redeploy, a frame from %s at %s: %s, want 202", f.device, f.at.Format(time.TimeOnly), f.result)
	}
	for _, d := range s.disconnects(t, statusFrom, s.spread) {
		t.Errorf("during the redeploy, device %s was flagged disconnected at %s, though it sent every second",
			d.GetDeviceId(), d.GetDetectedAt().AsTime().Local().Format(time.TimeOnly))
	}
	if n := load.sent(); n == 0 {
		t.Error("the load sent no frames")
	}

	// Without REDEPLOY_FORCE, as `make redeploy` runs it: every copy is now
	// current, so nothing is replaced.
	out = redeploy(t, s, false, upToDateTimeout)
	for _, svc := range redeployTargets {
		if !strings.Contains(out, svc+": up to date\n") {
			t.Errorf("a second redeploy, without REDEPLOY_FORCE, didn't find %s up to date; output:\n%s", svc, out)
		}
	}
}

// redeploy runs infra/redeploy.sh on the targets and returns its output,
// failing the test if it fails or takes longer than timeout. On a timeout it
// kills the script's whole process group, its docker calls too, and waits at
// most 10 s more for them. In its own process group, the script doesn't get
// a Ctrl-C sent to `go test`: an interrupted test lets it finish the
// replacement in hand rather than stop halfway.
func redeploy(t *testing.T, s *stack, force bool, timeout time.Duration) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", append([]string{"../../infra/redeploy.sh"}, redeployTargets...)...) //nolint:gosec // fixed command
	cmd.Env = append(os.Environ(), "COMPOSE_FILE="+s.composeFile, "REDEPLOY_FORCE=",
		"REDEPLOY_HEALTHY_TIMEOUT="+strconv.Itoa(redeployHealthyTimeout))
	if force {
		cmd.Env = append(cmd.Env, "REDEPLOY_FORCE=1")
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = 10 * time.Second
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("infra/redeploy.sh %v (REDEPLOY_FORCE=%v): %v; output:\n%s", redeployTargets, force, err, out)
	}
	return string(out)
}
