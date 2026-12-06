package workers

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	// replicaWaitTimeout is how long a batch waits for the Redis replica to
	// confirm it holds the batch's writes before it's committed anyway.
	replicaWaitTimeout = 500 * time.Millisecond
	// replicaCheckTimeout bounds a whole check: the WAIT plus a round trip.
	replicaCheckTimeout = replicaWaitTimeout + time.Second
	// replicaSkipFor is how long, after the replica didn't confirm in time,
	// batches are committed without waiting for it: while it's down, only
	// one batch in this long pays replicaWaitTimeout.
	replicaSkipFor = 10 * time.Second
	// replicatedKey is written by every barrier, so the WAIT after it covers
	// every write made before it (see replicaBarrier).
	replicatedKey = "workers-replicated"
)

// replicaResult is what a replicaBarrier found.
type replicaResult int

const (
	// replicaConfirmed: the replica holds every write made before the check.
	replicaConfirmed replicaResult = iota
	// replicaTimedOut: the replica didn't confirm in time. The batch is
	// committed anyway: the replica is presumably the instance that's down.
	// Checks are skipped for skipFor.
	replicaTimedOut
	// replicaSkipped: a check timed out less than skipFor ago, so none was
	// made. The batch is committed.
	replicaSkipped
	// replicaUnknown: the check itself failed, as when the primary stops,
	// so the writes may be lost in the failover. The batch must be written
	// again before it's committed.
	replicaUnknown
	// replicaPrimaryChanged: the primary isn't the one the previous check
	// (or the seed) ran on, so some of the batch's writes may have gone to
	// the old one and been lost in the failover. The batch must be written
	// again before it's committed.
	replicaPrimaryChanged
)

// replicaBarrier makes sure the Redis replica holds a batch's writes before
// its offsets are committed (#139). Replication is asynchronous, so without
// it a primary that stops just after acknowledging a batch could take the
// batch's window samples with it while Kafka has its offsets committed:
// they'd never be read again, and a sustained breach could go unalerted.
//
// WAIT waits for the replicas to acknowledge the replication offset of the
// connection's own last write, and a pooled client spreads commands over
// connections. So the barrier writes replicatedKey and WAITs in one
// pipeline, on one connection: that write's offset is past every write made
// before it, on any connection.
//
// A confirmation only covers the server the barrier ran on, and a batch's
// writes can straddle a failover: the window write lands on the old primary,
// which dies before replicating it, and the later steps and the barrier run
// on the new one. So every check also reads the primary's replication ID
// (master_replid), which a promotion changes, and a batch that sees a
// different one from the previous check is written again.
type replicaBarrier struct {
	// probe reads the primary's replication ID and, if timeout > 0, writes
	// replicatedKey and WAITs up to timeout for one replica, returning how
	// many acknowledged (probeReplica).
	probe     func(ctx context.Context, timeout time.Duration) (acked int64, replID string, err error)
	timeout   time.Duration
	skipFor   time.Duration
	skipUntil time.Time
	// replID is the replication ID the previous check (or seed) saw.
	replID string
	now    func() time.Time
}

// newReplicaBarrier returns a barrier seeded with the current primary's
// replication ID, so a failover during the first batch is noticed too.
func newReplicaBarrier(ctx context.Context, rdb redis.Cmdable) (*replicaBarrier, error) {
	b := &replicaBarrier{
		probe: func(ctx context.Context, timeout time.Duration) (int64, string, error) {
			return probeReplica(ctx, rdb, timeout)
		},
		timeout: replicaWaitTimeout, skipFor: replicaSkipFor, now: time.Now,
	}
	_, id, err := b.probe(ctx, 0)
	if err != nil {
		return nil, fmt.Errorf("read the replication ID: %w", err)
	}
	b.replID = id
	return b, nil
}

// check waits for the replica. It isn't safe for concurrent use; the
// consumer calls it from one goroutine.
func (b *replicaBarrier) check(ctx context.Context) (replicaResult, error) {
	skip := b.now().Before(b.skipUntil)
	timeout := b.timeout
	if skip {
		timeout = 0 // still read the replication ID, but don't WAIT
	}
	acked, id, err := b.probe(ctx, timeout)
	if err != nil {
		return replicaUnknown, fmt.Errorf("wait for the replica: %w", err)
	}
	if id != b.replID {
		b.replID = id
		return replicaPrimaryChanged, nil
	}
	if skip {
		return replicaSkipped, nil
	}
	if acked < 1 {
		b.skipUntil = b.now().Add(b.skipFor)
		return replicaTimedOut, nil
	}
	return replicaConfirmed, nil
}

// probeReplica reads the primary's replication ID and, if timeout > 0,
// writes replicatedKey and WAITs up to timeout for one replica, all in one
// pipeline, so on one server. It returns how many replicas acknowledged.
func probeReplica(ctx context.Context, rdb redis.Cmdable, timeout time.Duration) (int64, string, error) {
	// Pipeliner has no Wait: WAIT is sent as is, its timeout in ms. ctx's
	// deadline (replicaCheckTimeout) outlasts it by a round trip.
	var wait *redis.Cmd
	var info *redis.StringCmd
	if _, err := rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		if timeout > 0 {
			p.Set(ctx, replicatedKey, "1", time.Minute)
			wait = p.Do(ctx, "wait", 1, timeout.Milliseconds())
		}
		info = p.Info(ctx, "replication")
		return nil
	}); err != nil {
		return 0, "", err
	}
	id, err := parseReplID(info.Val())
	if err != nil {
		return 0, "", err
	}
	if wait == nil {
		return 0, id, nil
	}
	acked, err := wait.Int64()
	return acked, id, err
}

// parseReplID returns master_replid from INFO replication's output.
func parseReplID(info string) (string, error) {
	for line := range strings.Lines(info) {
		if id, ok := strings.CutPrefix(strings.TrimSpace(line), "master_replid:"); ok && id != "" {
			return id, nil
		}
	}
	return "", errors.New("INFO replication has no master_replid")
}
