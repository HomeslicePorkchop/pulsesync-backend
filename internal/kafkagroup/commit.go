package kafkagroup

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Offsets are per topic and partition, as kgo commits them.
type Offsets = map[string]map[int32]kgo.EpochOffset

// syncCommitter is the part of *kgo.Client a Commits commits through.
type syncCommitter interface {
	CommitOffsetsSync(ctx context.Context, offsets Offsets, onDone func(*kgo.Client, *kmsg.OffsetCommitRequest, *kmsg.OffsetCommitResponse, error))
}

// Commits commits processed records for a consumer that carries on when a
// commit fails: the offsets are kept and committed again with the next
// Commit, until it succeeds (#14). Without that, a partition's committed
// offset stays behind until a later record on it is committed, which for a
// quiet topic can take hours, and the group's lag shows records long since
// processed. A partition whose commit fails with an error Kafka doesn't
// retry (an illegal generation, say: the instance was dropped from the group)
// or to a topic that's gone is dropped.
//
// Call Commit only from the poll loop, between a poll and AllowRebalance
// (BlockRebalanceOnPoll), so no rebalance runs meanwhile; and pass Revoked as
// the client's OnPartitionsRevoked and OnPartitionsLost, so the offsets of a
// partition another instance now owns aren't committed back over its own.
type Commits struct {
	mu      sync.Mutex
	pending Offsets
}

// Commit commits rs, and every offset a failed commit left, through cl. The
// partitions that failed are kept for the next Commit, and err is the error
// of one of them; dropped lists those given up on instead.
func (c *Commits) Commit(ctx context.Context, cl syncCommitter, rs ...*kgo.Record) (dropped []string, err error) {
	c.mu.Lock()
	if c.pending == nil {
		c.pending = Offsets{}
	}
	for _, r := range rs {
		ps := c.pending[r.Topic]
		if ps == nil {
			ps = map[int32]kgo.EpochOffset{}
			c.pending[r.Topic] = ps
		}
		at := kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset + 1}
		if prev, ok := ps[r.Partition]; !ok || prev.Less(at) {
			ps[r.Partition] = at
		}
	}
	offsets := make(Offsets, len(c.pending))
	for t, ps := range c.pending {
		offsets[t] = maps.Clone(ps)
	}
	c.mu.Unlock()
	if len(offsets) == 0 {
		return nil, nil
	}

	failed := commitOffsets(ctx, cl, offsets)
	c.mu.Lock()
	defer c.mu.Unlock()
	for t, ps := range offsets {
		for p, at := range ps {
			// Keep it if it failed and may yet succeed, or a later Commit
			// has moved it on since.
			if c.pending[t][p] != at {
				continue
			}
			if perr, ok := failed[t][p]; ok {
				if retriable(perr) {
					err = cmp.Or(err, perr)
					continue
				}
				dropped = append(dropped, fmt.Sprintf("%s[%d]: %v", t, p, perr))
			}
			delete(c.pending[t], p)
		}
		if len(c.pending[t]) == 0 {
			delete(c.pending, t)
		}
	}
	return dropped, err
}

// retriable reports whether a commit that failed with err may succeed later.
// A failed request (a timeout, a broken connection), rather than an error
// Kafka gave for the partition, may. An unknown topic or partition is
// retriable to Kafka, but a commit to a deleted or recreated topic never
// succeeds.
func retriable(err error) bool {
	if errors.Is(err, kerr.UnknownTopicOrPartition) || errors.Is(err, kerr.UnknownTopicID) {
		return false
	}
	var kerrErr *kerr.Error
	return !errors.As(err, &kerrErr) || kerrErr.Retriable
}

// commitOffsets commits offsets through cl. It returns each partition that
// failed with its error (all of them if the request did).
func commitOffsets(ctx context.Context, cl syncCommitter, offsets Offsets) map[string]map[int32]error {
	failed := map[string]map[int32]error{}
	fail := func(t string, p int32, err error) {
		if failed[t] == nil {
			failed[t] = map[int32]error{}
		}
		failed[t][p] = err
	}
	cl.CommitOffsetsSync(ctx, offsets, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			for t, ps := range offsets {
				for p := range ps {
					fail(t, p, err)
				}
			}
			return
		}
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if perr := kerr.ErrorForCode(p.ErrorCode); perr != nil {
					fail(t.Topic, p.Partition, perr)
				}
			}
		}
	})
	return failed
}

// Pending reports whether a failed commit has left offsets to commit.
func (c *Commits) Pending() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending) > 0
}

// Revoked forgets the offsets of partitions the client no longer owns. Its
// signature is kgo's OnPartitionsRevoked and OnPartitionsLost.
func (c *Commits) Revoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for t, ps := range revoked {
		for _, p := range ps {
			delete(c.pending[t], p)
		}
		if len(c.pending[t]) == 0 {
			delete(c.pending, t)
		}
	}
}
