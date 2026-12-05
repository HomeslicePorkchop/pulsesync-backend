package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// closer closes alert conditions once no breach has kept them open for
// clearAfter, publishing an AlertCleared for each (#36). Every worker runs
// one; closingScript hands each due condition to one of them at a time, and
// one that dies part way is taken again after takeOver, so a condition the
// closer takes is announced at least once. (A breach that reopens a
// condition before any closer takes it publishes its clear instead, once,
// without retrying: see consumer.process.)
type closer struct {
	take        func(ctx context.Context, limit int64, takeOver time.Duration) ([]closing, error)
	publish     publishFunc
	markClosed  func(context.Context, []closing) error
	takeOver    time.Duration
	batch       int64
	stepTimeout time.Duration
	m           *metrics
	log         *slog.Logger

	// pending is a publish that outlasted stepTimeout, and the conditions
	// and clears it's for. An idempotent produce already sent can't be
	// cancelled, so the next closeDue waits for it rather than starting
	// another: a Kafka outage holds one per worker.
	pending        <-chan error
	pendingCs      []closing
	pendingCleared []*pulsesyncv1.AlertCleared
	// pendingLate is set once pending is reported as late. The producer
	// retries until Kafka answers, so it may stay pending for as long as
	// Kafka is down.
	pendingLate bool
}

// errPending is closeDue's answer while a publish it has reported as late
// is still pending: not a new failure, as nothing was tried again.
var errPending = errors.New("alert condition: waiting for a pending publish")

// run closes due conditions every interval until ctx is cancelled. A close
// interrupted by shutdown is left for another worker.
func (c *closer) run(ctx context.Context, interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		// A full batch may mean more are due: carry on without waiting.
		for {
			n, err := c.closeDue(ctx)
			if errors.Is(err, errPending) {
				c.log.Debug("closing alert conditions waits for a pending publish")
				break
			}
			if err != nil {
				if ctx.Err() == nil {
					c.m.closeErrors.Inc()
					c.m.countRejected(err)
					c.log.Warn("closing alert conditions failed; retrying", slog.Any("error", err))
				}
				break
			}
			if int64(n) < c.batch {
				break
			}
		}
	}
}

// closeDue takes the due conditions, publishes their clears and removes
// them, each step bounded by stepTimeout. It returns how many it took. If a
// publish is pending, it waits for that instead of taking more.
func (c *closer) closeDue(ctx context.Context) (int, error) {
	if c.pending == nil {
		stepCtx, cancel := context.WithTimeout(ctx, c.stepTimeout)
		cs, err := c.take(stepCtx, c.batch, c.takeOver)
		cancel()
		if err != nil || len(cs) == 0 {
			return 0, err
		}
		cleared := make([]*pulsesyncv1.AlertCleared, 0, len(cs))
		for _, cl := range cs {
			patientID, r, ok := parseConditionKey(cl.key)
			if !ok {
				// Not a key the workers write; markClosed drops it below. The
				// patient ID is logged under its own key, so it's hashed.
				patientID, _, _ = strings.Cut(strings.TrimPrefix(cl.key, "alert:{"), "}")
				c.log.Error("alert condition with a malformed key dropped", slog.String("patient_id", patientID), slog.String("alert_id", cl.alertID))
				continue
			}
			cleared = append(cleared, newCleared(patientID, r, cl.alertID, cl.at))
		}
		if len(cleared) == 0 {
			return len(cs), c.mark(ctx, cs)
		}
		c.pending, c.pendingCs, c.pendingCleared = c.publish(nil, cleared, nil), cs, cleared
	}
	stepCtx, cancel := context.WithTimeout(ctx, c.stepTimeout)
	defer cancel()
	select {
	case err := <-c.pending:
		cs, cleared := c.pendingCs, c.pendingCleared
		c.pending, c.pendingCs, c.pendingCleared, c.pendingLate = nil, nil, nil, false
		if err != nil {
			// Left closing in Redis, to be taken again after takeOver.
			return 0, err
		}
		countCleared(c.m, c.log, cleared)
		return len(cs), c.mark(ctx, cs)
	case <-stepCtx.Done():
		// Waited for again next time. If it outlasts takeOver, another
		// closer may take the conditions again and publish them twice.
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if !c.pendingLate {
			c.pendingLate = true
			return 0, fmt.Errorf("alert condition: clears not published within %v; still waiting: %w", c.stepTimeout, stepCtx.Err())
		}
		return 0, errPending
	}
}

// mark removes closed conditions, bounded by stepTimeout.
func (c *closer) mark(ctx context.Context, cs []closing) error {
	stepCtx, cancel := context.WithTimeout(ctx, c.stepTimeout)
	defer cancel()
	return c.markClosed(stepCtx, cs)
}
