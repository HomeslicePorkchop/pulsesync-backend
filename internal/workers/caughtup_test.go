package workers

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// listed returns ListedOffsets of the telemetry topic, by partition.
func listed(offsets map[int32]int64) kadm.ListedOffsets {
	ps := map[int32]kadm.ListedOffset{}
	for p, o := range offsets {
		ps[p] = kadm.ListedOffset{Topic: Topic, Partition: p, Offset: o}
	}
	return kadm.ListedOffsets{Topic: ps}
}

// committedAt returns the group's committed offsets, by partition.
func committedAt(offsets map[int32]int64) kadm.OffsetResponses {
	ps := map[int32]kadm.OffsetResponse{}
	for p, o := range offsets {
		ps[p] = kadm.OffsetResponse{Offset: kadm.Offset{Topic: Topic, Partition: p, At: o}}
	}
	return kadm.OffsetResponses{Topic: ps}
}

func TestRecordedUpTo(t *testing.T) {
	after := listed(map[int32]int64{0: 10, 1: 4, 2: 7})
	for name, tt := range map[string]struct {
		committed kadm.OffsetResponses
		quiet     map[int32]bool
		want      bool
	}{
		"every partition committed to its offset then": {committedAt(map[int32]int64{0: 10, 1: 4, 2: 7}), nil, true},
		"and past it":                               {committedAt(map[int32]int64{0: 15, 1: 4, 2: 9}), nil, true},
		"one partition short of it":                 {committedAt(map[int32]int64{0: 10, 1: 3, 2: 7}), nil, false},
		"one never committed, with no record since": {committedAt(map[int32]int64{0: 10, 1: 4}), map[int32]bool{2: true}, true},
		"one never committed, with records since":   {committedAt(map[int32]int64{0: 10, 1: 4}), map[int32]bool{1: true}, false},
		"one never committed, not known quiet":      {committedAt(map[int32]int64{0: 10, 1: 4}), nil, false},
	} {
		if got := recordedUpTo(after, tt.committed, tt.quiet); got != tt.want {
			t.Errorf("%s: recordedUpTo = %v, want %v", name, got, tt.want)
		}
	}
	if recordedUpTo(nil, committedAt(map[int32]int64{0: 10}), nil) {
		t.Error("with no partitions listed, recordedUpTo = true, want false")
	}
}

// newTestCaughtUp checks against the given offsets, at testTime.
func newTestCaughtUp(after, end *kadm.ListedOffsets, committed *kadm.OffsetResponses) (*caughtUp, *int) {
	endCalls := 0
	return &caughtUp{
		after:     func(context.Context, int64) (kadm.ListedOffsets, error) { return *after, nil },
		end:       func(context.Context) (kadm.ListedOffsets, error) { endCalls++; return *end, nil },
		committed: func(context.Context) (kadm.OffsetResponses, error) { return *committed, nil },
		maxLag:    30 * time.Second,
		now:       func() time.Time { return testTime },
		m:         newMetrics(),
		log:       slog.New(slog.DiscardHandler),
	}, &endCalls
}

func TestCaughtUpMovesOnOnlyWhenRecorded(t *testing.T) {
	after, end := listed(map[int32]int64{0: 10, 1: 4}), listed(map[int32]int64{0: 10, 1: 4})
	committed := committedAt(map[int32]int64{0: 9, 1: 4})
	c, endCalls := newTestCaughtUp(&after, &end, &committed)
	// Kept in milliseconds, as Kafka's timestamps are.
	want := testTime.Add(-caughtUpSlack).Truncate(time.Millisecond)

	if err := c.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.time(); ok {
		t.Fatal("caught up with partition 0 behind")
	}
	committed = committedAt(map[int32]int64{0: 10, 1: 4})
	if err := c.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	if at, ok := c.time(); !ok || !at.Equal(want) {
		t.Fatalf("time() = %v, %v; want %v", at, ok, want)
	}
	if *endCalls != 0 {
		t.Errorf("end offsets listed %d times with every partition committed, want 0", *endCalls)
	}

	// Behind again later: the time stands still.
	c.now = func() time.Time { return testTime.Add(10 * time.Second) }
	after = listed(map[int32]int64{0: 30, 1: 4})
	if err := c.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	if at, _ := c.time(); !at.Equal(want) {
		t.Errorf("time() = %v while behind, want it still at %v", at, want)
	}
	// A check from an earlier clock doesn't move it back.
	committed = committedAt(map[int32]int64{0: 30, 1: 4})
	c.now = func() time.Time { return testTime.Add(-time.Minute) }
	if err := c.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	if at, _ := c.time(); !at.Equal(want) {
		t.Errorf("time() = %v after a check from an earlier clock, want it still at %v", at, want)
	}
}

// While the workers keep up with a lag over the slack, the time trails now
// by that lag: it moves on to the newest earlier listing they've passed.
func TestCaughtUpTrailsASteadyLag(t *testing.T) {
	var after, end kadm.ListedOffsets
	committed := committedAt(map[int32]int64{0: 100})
	c, _ := newTestCaughtUp(&after, &end, &committed)
	at := func() time.Time { t, _ := c.time(); return t }
	// Each second, 10 more frames; the workers commit 2 s behind.
	for s := range int64(10) {
		c.now = func() time.Time { return testTime.Add(time.Duration(s) * time.Second) }
		after = listed(map[int32]int64{0: 100 + 10*s})
		committed = committedAt(map[int32]int64{0: 100 + 10*max(s-2, 0)})
		if err := c.check(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// At 9 s the workers have committed the frames from 7 s: the listing
	// from then, 1 s before it, is the newest they've passed.
	if want := testTime.Add(7*time.Second - caughtUpSlack).Truncate(time.Millisecond); !at().Equal(want) {
		t.Errorf("time() = %v with a steady 2 s lag, want %v", at(), want)
	}
	if len(c.samples) != 2 {
		t.Errorf("%d listings kept, want the 2 not yet passed", len(c.samples))
	}
	// Listings older than maxLag are dropped.
	c.now = func() time.Time { return testTime.Add(time.Hour) }
	after = listed(map[int32]int64{0: 1000})
	if err := c.check(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(c.samples) != 1 {
		t.Errorf("%d listings kept an hour later, want only the new one", len(c.samples))
	}
}

func TestCaughtUpWithAPartitionNeverCommitted(t *testing.T) {
	// Partition 1 is never committed; its end is 4.
	for name, tt := range map[string]struct {
		sinceStart int64 // its first offset since the worker started
		want       bool
	}{
		"no record since the worker started":            {4, true},
		"a record since, maybe in hand before a commit": {3, false},
	} {
		after, end := listed(map[int32]int64{0: 10, 1: 4}), listed(map[int32]int64{0: 10, 1: 4})
		committed := committedAt(map[int32]int64{0: 10})
		c, _ := newTestCaughtUp(&after, &end, &committed)
		c.started = testTime.Add(-time.Hour)
		c.after = func(_ context.Context, ms int64) (kadm.ListedOffsets, error) {
			if ms == c.started.UnixMilli() {
				return listed(map[int32]int64{0: 2, 1: tt.sinceStart}), nil
			}
			return after, nil
		}
		if err := c.check(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, ok := c.time(); ok != tt.want {
			t.Errorf("%s: caught up = %v, want %v", name, ok, tt.want)
		}
	}
}

func TestCaughtUpCheckFailures(t *testing.T) {
	failed := errors.New("kafka down")
	for name, c := range map[string]*caughtUp{
		"after":     {after: func(context.Context, int64) (kadm.ListedOffsets, error) { return nil, failed }},
		"committed": {after: func(context.Context, int64) (kadm.ListedOffsets, error) { return listed(map[int32]int64{0: 1}), nil }, committed: func(context.Context) (kadm.OffsetResponses, error) { return nil, failed }},
		"a partition's error": {after: func(context.Context, int64) (kadm.ListedOffsets, error) {
			return kadm.ListedOffsets{Topic: {0: {Topic: Topic, Err: failed}}}, nil
		}},
	} {
		c.now = func() time.Time { return testTime }
		if err := c.check(t.Context()); !errors.Is(err, failed) {
			t.Errorf("%s failing: check() = %v, want it", name, err)
		}
		if _, ok := c.time(); ok {
			t.Errorf("%s failing: caught up", name)
		}
	}
}

func TestCaughtUpRunCountsFailures(t *testing.T) {
	c := &caughtUp{
		after: func(context.Context, int64) (kadm.ListedOffsets, error) { return nil, errors.New("kafka down") },
		now:   time.Now, m: newMetrics(), log: slog.New(slog.DiscardHandler),
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		c.run(ctx, 10*time.Millisecond)
		close(done)
	}()
	waitFor(t, func() bool { return testutil.ToFloat64(c.m.caughtUpErrors) >= 2 })
	cancel()
	<-done
}

// The sweep takes the devices due by the time upTo returns.
func TestSweeperGoesByUpTo(t *testing.T) {
	s, marked := newTestSweeper([]silent{testSilent("sim-dev-00001", false, 0)}, func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
		done := make(chan error, 1)
		done <- nil
		return done
	})
	var upTo []time.Time
	take := s.take
	s.take = func(ctx context.Context, limit int64, takeOver time.Duration, at time.Time) (takenDevices, error) {
		upTo = append(upTo, at)
		return take(ctx, limit, takeOver, at)
	}
	caught := testTime.Add(3 * time.Second)
	s.upTo = func() time.Time { return caught }
	if _, err := s.sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(upTo) != 1 || !upTo[0].Equal(caught) || len(*marked) != 1 {
		t.Errorf("took up to %v, marking %v; want once, up to %v", upTo, *marked, caught)
	}
}

// upTo goes by the time caught up to, but no more than maxLag before now,
// counting each sweep that goes by maxLag.
func TestCaughtUpUpTo(t *testing.T) {
	now := testTime.Truncate(time.Millisecond)
	c := &caughtUp{maxLag: 30 * time.Second, started: now, now: func() time.Time { return now }, m: newMetrics(), log: slog.New(slog.DiscardHandler)}
	fallbacks := func() float64 { return testutil.ToFloat64(c.m.caughtUpFallbacks) }

	// Just started, no check yet: maxLag before now, not counted.
	if got := c.upTo(); !got.Equal(now.Add(-30*time.Second)) || fallbacks() != 0 {
		t.Errorf("before the first check, upTo() = %v (%v fallbacks), want %v uncounted", got, fallbacks(), now.Add(-30*time.Second))
	}
	// Caught up recently: that time.
	c.at.Store(now.Add(-2 * time.Second).UnixMilli())
	if got := c.upTo(); !got.Equal(now.Add(-2*time.Second)) || fallbacks() != 0 {
		t.Errorf("caught up 2 s ago: upTo() = %v (%v fallbacks)", got, fallbacks())
	}
	// Caught up to a time ahead of now (the clock stepped back): now.
	c.at.Store(now.Add(time.Minute).UnixMilli())
	if got := c.upTo(); !got.Equal(now) {
		t.Errorf("caught up to a minute ahead: upTo() = %v, want now", got)
	}
	c.at.Store(now.Add(-2 * time.Second).UnixMilli())
	// Behind by more than maxLag: maxLag before now, counted each time.
	now = now.Add(time.Minute)
	for range 2 {
		if got := c.upTo(); !got.Equal(now.Add(-30 * time.Second)) {
			t.Errorf("62 s behind: upTo() = %v, want %v", got, now.Add(-30*time.Second))
		}
	}
	if fallbacks() != 2 {
		t.Errorf("%v fallbacks counted, want 2", fallbacks())
	}
	// Just started and checked, but not caught up (a backlog after an
	// outage): maxLag before now, counted.
	c = &caughtUp{maxLag: 30 * time.Second, started: now, now: func() time.Time { return now }, m: newMetrics(), log: slog.New(slog.DiscardHandler)}
	c.checked.Store(true)
	if got := c.upTo(); !got.Equal(now.Add(-30*time.Second)) || testutil.ToFloat64(c.m.caughtUpFallbacks) != 1 {
		t.Errorf("checked but never caught up: upTo() = %v, %v fallbacks; want %v, 1", got, testutil.ToFloat64(c.m.caughtUpFallbacks), now.Add(-30*time.Second))
	}
}

// The lag gauge measures from the worker's start until the first check
// finds the workers caught up, so it never reads 0 while they're behind.
func TestCaughtUpLagGaugeBeforeTheFirstCheck(t *testing.T) {
	start := time.Now()
	c := &caughtUp{
		after:   func(context.Context, int64) (kadm.ListedOffsets, error) { return nil, errors.New("kafka down") },
		maxLag:  30 * time.Second,
		started: start.Add(-20 * time.Second),
		now:     time.Now, m: newMetrics(), log: slog.New(slog.DiscardHandler),
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		c.run(ctx, 10*time.Millisecond)
		close(done)
	}()
	waitFor(t, func() bool { return testutil.ToFloat64(c.m.caughtUpLag) >= 20 })
	cancel()
	<-done
}
