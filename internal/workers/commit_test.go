package workers

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// fakeGroup is a consumer group client that returns one batch, then nothing
// (polls block until their context ends), and fails the first commit.
type fakeGroup struct {
	mu        sync.Mutex
	batch     []*kgo.Record
	deadlines []bool // whether each poll had a deadline
	commits   []string
	failFirst bool
}

func (f *fakeGroup) PollRecords(ctx context.Context, _ int) kgo.Fetches {
	f.mu.Lock()
	_, hasDeadline := ctx.Deadline()
	f.deadlines = append(f.deadlines, hasDeadline)
	batch := f.batch
	f.batch = nil
	f.mu.Unlock()
	if batch != nil {
		return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: Topic, Partitions: []kgo.FetchPartition{{Records: batch}}}}}}
	}
	<-ctx.Done()
	return kgo.NewErrFetch(ctx.Err())
}

func (f *fakeGroup) AllowRebalance() {}

func (f *fakeGroup) commit(kind string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commits = append(f.commits, kind)
	if f.failFirst {
		f.failFirst = false
		return errors.New("coordinator unavailable")
	}
	return nil
}

func (f *fakeGroup) CommitRecords(context.Context, ...*kgo.Record) error { return f.commit("records") }
func (f *fakeGroup) CommitUncommittedOffsets(context.Context) error      { return f.commit("uncommitted") }

// A batch whose commit fails is committed again within a second, though no
// more records come, so its partition doesn't hold the heartbeat sweep's
// caught-up time back (#100). The polls that give up to retry aren't logged
// as fetch failures.
func TestConsumerRetriesAFailedCommit(t *testing.T) {
	f := &fakeGroup{batch: []*kgo.Record{{Topic: Topic, Value: marshal(t, frame())}}, failFirst: true}
	var logged bytes.Buffer
	c := newTestConsumer(func(_ context.Context, frames []*pulsesyncv1.TelemetryFrame, _ time.Time) ([]bool, int64, error) {
		return make([]bool, len(frames)), 0, nil
	})
	c.kafka = f
	c.log = slog.New(slog.NewTextHandler(&logged, nil))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.run(ctx) }()
	waitFor(t, func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.commits) == 2
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.commits[0] != "records" || f.commits[1] != "uncommitted" {
		t.Errorf("commits = %v, want the batch's records, then the uncommitted offsets again", f.commits)
	}
	// The poll after the failed commit gives up after a second; once the
	// retry succeeded, polls wait again.
	if len(f.deadlines) < 3 || f.deadlines[0] || !f.deadlines[1] || f.deadlines[len(f.deadlines)-1] {
		t.Errorf("polls with a deadline = %v, want only those between the failure and the retry", f.deadlines)
	}
	if got := testutil.ToFloat64(c.m.commitErrors); got != 1 {
		t.Errorf("workers_commit_errors_total = %v, want 1", got)
	}
	if strings.Contains(logged.String(), "fetch failed") {
		t.Errorf("a poll that gave up was logged as a fetch failure:\n%s", logged.String())
	}
}
