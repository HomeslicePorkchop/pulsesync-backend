package kafkagroup

import (
	"context"
	"errors"
	"maps"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// fakeCommitter records each commit and fails it with err, or each
// partition with its error in partitionErrs.
type fakeCommitter struct {
	err           error
	partitionErrs map[int32]*kerr.Error
	commits       []Offsets
}

func (f *fakeCommitter) CommitOffsetsSync(_ context.Context, offsets Offsets, onDone func(*kgo.Client, *kmsg.OffsetCommitRequest, *kmsg.OffsetCommitResponse, error)) {
	f.commits = append(f.commits, offsets)
	resp := kmsg.NewPtrOffsetCommitResponse()
	for t, ps := range offsets {
		rt := kmsg.NewOffsetCommitResponseTopic()
		rt.Topic = t
		for p := range ps {
			rp := kmsg.NewOffsetCommitResponseTopicPartition()
			rp.Partition = p
			if perr, ok := f.partitionErrs[p]; ok {
				rp.ErrorCode = perr.Code
			}
			rt.Partitions = append(rt.Partitions, rp)
		}
		resp.Topics = append(resp.Topics, rt)
	}
	onDone(nil, nil, resp, f.err)
}

func (f *fakeCommitter) last() Offsets { return f.commits[len(f.commits)-1] }

func rec(p int32, offset int64) *kgo.Record {
	return &kgo.Record{Topic: "alerts", Partition: p, Offset: offset}
}

func at(offset int64) kgo.EpochOffset { return kgo.EpochOffset{Offset: offset} }

// TestCommitsRetryFailedCommits checks a failed commit's offsets go with the
// next commit until one succeeds (#14), so a quiet partition's committed
// offset doesn't stay behind.
func TestCommitsRetryFailedCommits(t *testing.T) {
	var c Commits
	f := &fakeCommitter{err: errors.New("connection reset")}
	if _, err := c.Commit(t.Context(), f, rec(0, 4), rec(0, 9), rec(1, 2)); err == nil {
		t.Fatal("Commit() error = nil, want the commit's error")
	}
	if !c.Pending() {
		t.Fatal("Pending() = false after a failed commit")
	}

	// Still failing, now per partition: the next batch's offsets join them.
	f.err = nil
	f.partitionErrs = map[int32]*kerr.Error{0: kerr.NotCoordinator, 1: kerr.NotCoordinator, 2: kerr.NotCoordinator}
	if _, err := c.Commit(t.Context(), f, rec(1, 3), rec(2, 0)); !errors.Is(err, kerr.NotCoordinator) {
		t.Fatalf("Commit() error = %v, want %v", err, kerr.NotCoordinator)
	}
	want := Offsets{"alerts": {0: at(10), 1: at(4), 2: at(1)}}
	if got := f.last(); !equal(got, want) {
		t.Errorf("committed %v, want %v", got, want)
	}

	// A retry with no new records commits them all, and clears them.
	f.partitionErrs = nil
	if _, err := c.Commit(t.Context(), f); err != nil {
		t.Fatal(err)
	}
	if got := f.last(); !equal(got, want) {
		t.Errorf("retry committed %v, want %v", got, want)
	}
	if c.Pending() {
		t.Error("Pending() = true after a successful commit")
	}
	n := len(f.commits)
	if _, err := c.Commit(t.Context(), f); err != nil || len(f.commits) != n {
		t.Errorf("Commit() with nothing pending = %v and committed %d times, want nothing committed", err, len(f.commits)-n)
	}
}

// TestCommitsKeepOnlyWhatMaySucceed checks a partial failure keeps only the
// partitions that failed with an error Kafka retries: one that can't succeed
// mustn't keep every commit retrying.
func TestCommitsKeepOnlyWhatMaySucceed(t *testing.T) {
	var c Commits
	f := &fakeCommitter{partitionErrs: map[int32]*kerr.Error{1: kerr.NotCoordinator, 2: kerr.IllegalGeneration}}
	dropped, err := c.Commit(t.Context(), f, rec(0, 1), rec(1, 1), rec(2, 1))
	if err == nil {
		t.Fatal("Commit() error = nil, want the partitions' error")
	}
	if len(dropped) != 1 {
		t.Errorf("dropped %v, want partition 2 only", dropped)
	}

	f.partitionErrs = nil
	if _, err := c.Commit(t.Context(), f); err != nil {
		t.Fatal(err)
	}
	if got, want := f.last(), (Offsets{"alerts": {1: at(2)}}); !equal(got, want) {
		t.Errorf("retry committed %v, want only partition 1: %v", got, want)
	}

	// A deleted or recreated topic never succeeds, though Kafka retries it;
	// with nothing kept, there's no error to retry.
	f.partitionErrs = map[int32]*kerr.Error{0: kerr.UnknownTopicOrPartition, 1: kerr.UnknownTopicID}
	dropped, err = c.Commit(t.Context(), f, rec(0, 5), rec(1, 5))
	if err != nil || len(dropped) != 2 || c.Pending() {
		t.Errorf("Commit() to a topic that's gone = dropped %v, %v, pending %v; want both dropped, nil, nothing pending", dropped, err, c.Pending())
	}
}

// TestCommitsForgetRevokedPartitions checks a partition another instance
// now owns isn't committed back to where this one left it.
func TestCommitsForgetRevokedPartitions(t *testing.T) {
	var c Commits
	f := &fakeCommitter{err: errors.New("connection reset")}
	_, _ = c.Commit(t.Context(), f, rec(0, 4), rec(1, 2))
	c.Revoked(t.Context(), nil, map[string][]int32{"alerts": {0}})

	f.err = nil
	if _, err := c.Commit(t.Context(), f); err != nil {
		t.Fatal(err)
	}
	if got, want := f.last(), (Offsets{"alerts": {1: at(3)}}); !equal(got, want) {
		t.Errorf("committed %v after partition 0 was revoked, want %v", got, want)
	}

	f.err = errors.New("connection reset")
	_, _ = c.Commit(t.Context(), f, rec(1, 5))
	c.Revoked(t.Context(), nil, map[string][]int32{"alerts": {1}, "other": {0}})
	if c.Pending() {
		t.Error("Pending() = true with every partition revoked")
	}
}

func equal(a, b Offsets) bool {
	return maps.EqualFunc(a, b, maps.Equal)
}
