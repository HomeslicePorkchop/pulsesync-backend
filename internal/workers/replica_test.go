package workers

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// fakeProbe stands in for probeReplica: it reports acked replicas and the
// replication ID id, or err, and counts the WAITs (timeout > 0).
type fakeProbe struct {
	t     *testing.T
	acked int64
	id    string
	err   error
	waits int
}

func (f *fakeProbe) probe(_ context.Context, timeout time.Duration) (int64, string, error) {
	if timeout > 0 {
		f.waits++
		if timeout != replicaWaitTimeout {
			f.t.Errorf("waited %v, want %v", timeout, replicaWaitTimeout)
		}
	}
	if f.err != nil {
		return 0, "", f.err
	}
	return f.acked, f.id, nil
}

func newFakeBarrier(t *testing.T, now *time.Time) (*replicaBarrier, *fakeProbe) {
	f := &fakeProbe{t: t, id: "replid-1"}
	return &replicaBarrier{
		probe: f.probe, replID: "replid-1",
		timeout: replicaWaitTimeout, skipFor: replicaSkipFor, now: func() time.Time { return *now },
	}, f
}

func checkBarrier(t *testing.T, b *replicaBarrier, f *fakeProbe, want replicaResult, wantWaits int) {
	t.Helper()
	got, err := b.check(t.Context())
	if got != want || (err != nil) != (want == replicaUnknown) || f.waits != wantWaits {
		t.Fatalf("check() = %v, %v after %d waits; want %v after %d", got, err, f.waits, want, wantWaits)
	}
}

// TestReplicaBarrierSkipsWhileTheReplicaIsDown checks a replica that doesn't
// confirm in time is waited for again only after skipFor, so while it's
// down, batches mostly don't pay the timeout, and a failed check isn't taken
// as the replica being down.
func TestReplicaBarrierSkipsWhileTheReplicaIsDown(t *testing.T) {
	now := testTime
	b, f := newFakeBarrier(t, &now)

	f.acked = 1
	checkBarrier(t, b, f, replicaConfirmed, 1)
	f.err = errors.New("connection reset by peer")
	checkBarrier(t, b, f, replicaUnknown, 2)
	checkBarrier(t, b, f, replicaUnknown, 3) // a failed check doesn't start skipping
	f.err, f.acked = nil, 0
	checkBarrier(t, b, f, replicaTimedOut, 4)
	now = now.Add(replicaSkipFor - time.Millisecond)
	checkBarrier(t, b, f, replicaSkipped, 4)
	now = now.Add(time.Millisecond)
	f.acked = 1
	checkBarrier(t, b, f, replicaConfirmed, 5)
}

// TestReplicaBarrierNoticesANewPrimary checks a batch whose writes may
// straddle a failover is reported for writing again: the check runs on a
// primary with a different replication ID from the previous check's, even
// if the WAIT itself succeeded or was skipped (#139).
func TestReplicaBarrierNoticesANewPrimary(t *testing.T) {
	now := testTime
	b, f := newFakeBarrier(t, &now)

	f.acked = 1
	checkBarrier(t, b, f, replicaConfirmed, 1)
	// Promoted mid-batch: the new primary has no replica yet, but the batch
	// must not be committed as merely unreplicated.
	f.id, f.acked = "replid-2", 0
	checkBarrier(t, b, f, replicaPrimaryChanged, 2)
	// Written again, all on the new primary: now only unreplicated.
	checkBarrier(t, b, f, replicaTimedOut, 3)
	// While skipping, the ID is still read (without a WAIT).
	f.id = "replid-3"
	checkBarrier(t, b, f, replicaPrimaryChanged, 3)
	checkBarrier(t, b, f, replicaSkipped, 3)
}

func TestParseReplID(t *testing.T) {
	info := "# Replication\r\nrole:master\r\nconnected_slaves:1\r\nmaster_failover_state:no-failover\r\n" +
		"master_replid:f22501ab4ccf3f0ba3d011e6d9e7d66303316ddd\r\nmaster_replid2:0000000000000000000000000000000000000000\r\n"
	if id, err := parseReplID(info); err != nil || id != "f22501ab4ccf3f0ba3d011e6d9e7d66303316ddd" {
		t.Errorf("parseReplID() = %q, %v", id, err)
	}
	if _, err := parseReplID("# Replication\r\nrole:master\r\n"); err == nil {
		t.Error("parseReplID() without master_replid succeeded")
	}
}

func newReplicaTestConsumer(t *testing.T, results ...replicaResult) (c *consumer, processed, checks *int) {
	t.Helper()
	processed, checks = new(int), new(int)
	c = newTestConsumer(func(_ context.Context, frames []*pulsesyncv1.TelemetryFrame, _ time.Time) ([]bool, int64, error) {
		*processed++
		return make([]bool, len(frames)), 0, nil
	})
	c.replica = func(context.Context) (replicaResult, error) {
		*checks++
		if *checks > len(results) {
			return replicaUnknown, errors.New("primary gone")
		}
		r := results[*checks-1]
		if r == replicaUnknown {
			return r, errors.New("primary gone")
		}
		return r, nil
	}
	return c, processed, checks
}

// TestBatchIsWrittenAgainWhenTheReplicaCheckFails checks that a batch whose
// replica check fails, as when the primary stops right after the batch's
// writes, is written again (to the new primary) before it's committed:
// those writes may have been lost in the failover.
func TestBatchIsWrittenAgainWhenTheReplicaCheckFails(t *testing.T) {
	c, processed, checks := newReplicaTestConsumer(t, replicaUnknown, replicaConfirmed)
	if !c.processReplicated(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime) {
		t.Fatal("processReplicated() = false, want true")
	}
	if *processed != 2 || *checks != 2 {
		t.Errorf("processed %d times with %d checks, want 2 and 2", *processed, *checks)
	}
	if testutil.ToFloat64(c.m.redisErrors) != 1 || testutil.ToFloat64(c.m.unreplicated) != 0 {
		t.Error("want 1 Redis error and no unreplicated batch counted")
	}
}

// TestBatchIsCommittedWithoutTheReplica checks a replica that doesn't
// confirm in time (it's the instance that's down) doesn't hold batches up,
// and that each such batch is counted.
func TestBatchIsCommittedWithoutTheReplica(t *testing.T) {
	for _, r := range []replicaResult{replicaTimedOut, replicaSkipped} {
		c, processed, checks := newReplicaTestConsumer(t, r)
		if !c.processReplicated(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime) || *processed != 1 || *checks != 1 {
			t.Errorf("result %v: processed %d times with %d checks, want once each and true", r, *processed, *checks)
		}
		if testutil.ToFloat64(c.m.unreplicated) != 1 {
			t.Errorf("result %v: want 1 unreplicated batch counted", r)
		}
	}
}

func TestBatchWithoutReplicaCheck(t *testing.T) {
	c, processed, _ := newReplicaTestConsumer(t)
	c.replica = nil
	if !c.processReplicated(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime) || *processed != 1 {
		t.Errorf("processed %d times, want once", *processed)
	}
}

// TestReplicaCheckGivesUpOnlyAtShutdown checks a batch whose replica check
// keeps failing is never committed: at shutdown it's left for redelivery.
func TestReplicaCheckGivesUpOnlyAtShutdown(t *testing.T) {
	c, processed, _ := newReplicaTestConsumer(t)
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(250*time.Millisecond, cancel)
	if c.processReplicated(ctx, []*pulsesyncv1.TelemetryFrame{frame()}, testTime) {
		t.Error("processReplicated() = true while the replica check failed, want false at shutdown")
	}
	if *processed < 2 {
		t.Errorf("processed %d times, want the batch written again after a failed check", *processed)
	}
}

// TestBatchIsWrittenAgainWhenThePrimaryChanged checks a batch is written
// again, without a backoff or a Redis error counted, when the replica check
// finds a new primary.
func TestBatchIsWrittenAgainWhenThePrimaryChanged(t *testing.T) {
	c, processed, checks := newReplicaTestConsumer(t, replicaPrimaryChanged, replicaTimedOut)
	if !c.processReplicated(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime) {
		t.Fatal("processReplicated() = false, want true")
	}
	if *processed != 2 || *checks != 2 {
		t.Errorf("processed %d times with %d checks, want 2 and 2", *processed, *checks)
	}
	if testutil.ToFloat64(c.m.redisErrors) != 0 || testutil.ToFloat64(c.m.unreplicated) != 1 {
		t.Error("want no Redis error and 1 unreplicated batch counted")
	}
}

// TestPrimaryChangeAtShutdownLeavesTheBatch checks a new primary found after
// shutdown began doesn't start another pass, which wouldn't fit in the stop
// budget: the batch is left uncommitted, for redelivery.
func TestPrimaryChangeAtShutdownLeavesTheBatch(t *testing.T) {
	c, processed, checks := newReplicaTestConsumer(t, replicaPrimaryChanged, replicaConfirmed)
	ctx, cancel := context.WithCancel(t.Context())
	// Shutdown begins during the check. Without the shutdown check, the
	// batch would be written again and the second check would confirm it.
	check := c.replica
	c.replica = func(ctx context.Context) (replicaResult, error) {
		cancel()
		return check(ctx)
	}
	if c.processReplicated(ctx, []*pulsesyncv1.TelemetryFrame{frame()}, testTime) {
		t.Error("processReplicated() = true, want false at shutdown")
	}
	if *processed != 1 || *checks != 1 {
		t.Errorf("processed %d times with %d checks, want once each", *processed, *checks)
	}
}
