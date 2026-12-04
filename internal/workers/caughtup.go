package workers

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
)

// The heartbeat sweep can't tell a silent device from one whose frames are
// still waiting on the telemetry topic (#100). So it doesn't sweep up to
// now, but up to the time the workers have caught up to: one before which
// every frame on the topic has been recorded, since every partition's
// committed offset (the workers commit only after recording a batch) has
// passed its first record from then. While the workers keep up with a lag,
// that time trails now by the lag; while they're stuck (a rebalance after a
// crash, a restart, a slow Redis), it stands still, and no device is flagged
// or renotified until they catch up, for up to WORKERS_HEARTBEAT_MAX_LAG.
// Past that the sweep goes by that long before now: lag that long (a stuck
// partition, failing commits, a flood of one device's frames) would
// otherwise silence every disconnect alert, so it risks false alarms for
// devices whose frames are still waiting rather than missing real ones.

const (
	// caughtUpSlack is how far before now each check asks about: a frame
	// from then must be recorded for the time to move on to it. It allows
	// for batches in flight, and for frames whose timestamps (ingest's clock
	// when producing) aren't in offset order, by less than this. Detection
	// takes this much longer.
	caughtUpSlack = time.Second
	// caughtUpInterval is how often each worker checks, whatever
	// WORKERS_HEARTBEAT_INTERVAL: often enough that detection is late by
	// about a second, not so often that the Kafka requests can't finish.
	caughtUpInterval = time.Second
)

// caughtUp tracks the time the workers' consumer group has recorded the
// telemetry topic up to. Every worker keeps its own, from the whole group's
// offsets.
type caughtUp struct {
	// after lists each partition's first offset at or after a time (ms), or
	// its end offset if it has no record since; end lists the end offsets;
	// committed lists the group's committed offsets.
	after     func(ctx context.Context, ms int64) (kadm.ListedOffsets, error)
	end       func(ctx context.Context) (kadm.ListedOffsets, error)
	committed func(ctx context.Context) (kadm.OffsetResponses, error)
	// maxLag is how far before now the sweep goes by at most.
	maxLag time.Duration
	// started is when the worker started: before the first check that found
	// the workers caught up, how long it has waited is measured from then.
	started time.Time
	now     func() time.Time
	m       *metrics
	log     *slog.Logger

	// at is the time caught up to (Unix ms), 0 until the first check that
	// found the workers caught up.
	at atomic.Int64
	// checked is whether a check has finished, caught up or not.
	checked atomic.Bool
	// warned is when upTo last logged going by maxLag (only the sweeper
	// calls it).
	warned time.Time
	// samples are the listings the workers hadn't caught up to yet, oldest
	// first (only run uses them).
	samples []sample
}

// sample is one check's listing: each partition's first offset at or after
// t (or its end offset, if it had no record since), and which partitions
// had no record since t, of those the group had never committed.
type sample struct {
	t     time.Time
	after kadm.ListedOffsets
	quiet map[int32]bool
}

// newCaughtUp tracks group's progress on the telemetry topic through adm,
// letting the sweep go by maxLag before now at most.
func newCaughtUp(adm *kadm.Client, group string, maxLag time.Duration, m *metrics, log *slog.Logger) *caughtUp {
	return &caughtUp{
		after: func(ctx context.Context, ms int64) (kadm.ListedOffsets, error) {
			return adm.ListOffsetsAfterMilli(ctx, ms, Topic)
		},
		end:       func(ctx context.Context) (kadm.ListedOffsets, error) { return adm.ListEndOffsets(ctx, Topic) },
		committed: func(ctx context.Context) (kadm.OffsetResponses, error) { return adm.FetchOffsets(ctx, group) },
		maxLag:    maxLag,
		started:   time.Now(),
		now:       time.Now,
		m:         m,
		log:       log,
	}
}

// time returns the time the workers have caught up to, and false if no
// check has found them caught up yet.
func (c *caughtUp) time() (time.Time, bool) {
	ms := c.at.Load()
	return time.UnixMilli(ms), ms != 0
}

// since returns the time the workers have caught up to, or, before the
// first check that found them caught up, when the worker started.
func (c *caughtUp) since() time.Time {
	if at, ok := c.time(); ok {
		return at
	}
	return c.started
}

// upTo returns the time the sweep goes by: the time the workers have caught
// up to (never ahead of now, should the clock have been stepped back), but
// no more than maxLag before now. Until a check finds the workers caught up,
// nothing more is known than maxLag before now either. Going by maxLag is
// counted and logged (at most once a minute), except before the first check
// has finished: one that finds the workers caught up, as after most starts,
// leaves nothing to count.
func (c *caughtUp) upTo() time.Time {
	now := c.now()
	floor := now.Add(-c.maxLag)
	at, ok := c.time()
	switch {
	case ok && !at.Before(floor):
		if at.After(now) {
			return now
		}
		return at
	case !ok && !c.checked.Load():
		return floor
	}
	c.m.caughtUpFallbacks.Inc()
	if now.Sub(c.warned) >= time.Minute {
		c.warned = now
		c.log.Warn("the workers are further behind than WORKERS_HEARTBEAT_MAX_LAG: the heartbeat sweep goes by that long ago, so devices whose frames are still waiting may be flagged",
			slog.Duration("behind", now.Sub(c.since())), slog.Duration("max_lag", c.maxLag))
	}
	return floor
}

// run checks every interval until ctx is cancelled, each check allowed
// twice the interval. A failed check leaves the time where it was, so the
// sweep waits rather than guessing (up to maxLag).
func (c *caughtUp) run(ctx context.Context, interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		checkCtx, cancel := context.WithTimeout(ctx, 2*interval)
		err := c.check(checkCtx)
		cancel()
		c.checked.Store(true)
		if err != nil && ctx.Err() == nil {
			c.m.caughtUpErrors.Inc()
			c.log.Warn("couldn't check how far the workers have caught up; the heartbeat sweep waits", slog.Any("error", err))
		}
		c.m.caughtUpLag.Set(c.now().Sub(c.since()).Seconds())
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// check lists the offsets from caughtUpSlack before now, and moves the time
// on to the newest listing, this one or an earlier one, that the group's
// committed offsets have passed on every partition: every frame from before
// it is recorded. So while the workers keep up with a lag, the time trails
// now by that lag rather than standing still. Listings more than maxLag old
// are dropped, as the sweep doesn't wait that long.
func (c *caughtUp) check(ctx context.Context) error {
	now := c.now()
	t := now.Add(-caughtUpSlack)
	// First the offsets from then, then the committed ones: committed
	// offsets only grow, so the later they're read the better.
	after, err := c.after(ctx, t.UnixMilli())
	if err == nil {
		err = after.Error()
	}
	if err != nil {
		return fmt.Errorf("offsets after %v: %w", t, err)
	}
	committed, err := c.committed(ctx)
	if err == nil {
		err = committed.Error()
	}
	if err != nil {
		return fmt.Errorf("committed offsets: %w", err)
	}
	var quiet map[int32]bool
	if uncommitted(after, committed) {
		// A partition the group has never committed has had no frame
		// recorded since the group started: its frames may still be in
		// hand, before their first commit. So it's caught up only if it has
		// had none since this worker started, nor since t.
		quiet, err = c.quietSince(ctx, c.started)
		if err != nil {
			return err
		}
	}
	c.samples = append(c.samples, sample{t: t, after: after, quiet: quiet})
	for i := len(c.samples) - 1; i >= 0; i-- {
		if s := c.samples[i]; recordedUpTo(s.after, committed, s.quiet) {
			if ms := s.t.UnixMilli(); ms > c.at.Load() {
				c.at.Store(ms)
			}
			c.samples = c.samples[i+1:]
			break
		}
	}
	for len(c.samples) > 0 && c.samples[0].t.Before(now.Add(-c.maxLag)) {
		c.samples = c.samples[1:]
	}
	return nil
}

// quietSince returns the partitions that have had no record since t.
func (c *caughtUp) quietSince(ctx context.Context, t time.Time) (map[int32]bool, error) {
	since, err := c.after(ctx, t.UnixMilli())
	if err == nil {
		err = since.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("offsets after %v: %w", t, err)
	}
	end, err := c.end(ctx)
	if err == nil {
		err = end.Error()
	}
	if err != nil {
		return nil, fmt.Errorf("end offsets: %w", err)
	}
	quiet := map[int32]bool{}
	since.Each(func(o kadm.ListedOffset) {
		if e, ok := end.Lookup(o.Topic, o.Partition); ok && e.Offset == o.Offset {
			quiet[o.Partition] = true
		}
	})
	return quiet, nil
}

// uncommitted reports whether any partition in after has no committed
// offset.
func uncommitted(after kadm.ListedOffsets, committed kadm.OffsetResponses) bool {
	missing := false
	after.Each(func(o kadm.ListedOffset) {
		if _, ok := committed.Lookup(o.Topic, o.Partition); !ok {
			missing = true
		}
	})
	return missing
}

// recordedUpTo reports whether, on every partition, the group has committed
// past after's offset: every record before it is recorded. A partition with
// no commit counts only if it's quiet: it had no record since the time after
// was listed for. A committed offset is the next one to read.
func recordedUpTo(after kadm.ListedOffsets, committed kadm.OffsetResponses, quiet map[int32]bool) bool {
	if len(after) == 0 {
		return false // nothing listed: don't assume
	}
	ok := true
	after.Each(func(o kadm.ListedOffset) {
		if c, found := committed.Lookup(o.Topic, o.Partition); found {
			if c.At < o.Offset {
				ok = false
			}
			return
		}
		if !quiet[o.Partition] {
			ok = false
		}
	})
	return ok
}
