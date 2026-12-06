package workers

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// fakeNotifyConn plays back waits: each is a notification (nil), an error,
// or, for errBlock, a wait until the wait's context is done, as for a quiet
// or frozen server. Pings answer with ping, or block likewise if it's
// errBlock.
type fakeNotifyConn struct {
	waits []error
	ping  error
	pings int
}

var errBlock = errors.New("block until the context is done")

func (c *fakeNotifyConn) WaitForNotification(ctx context.Context) (*pgconn.Notification, error) {
	if len(c.waits) == 0 {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	err := c.waits[0]
	c.waits = c.waits[1:]
	if errors.Is(err, errBlock) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if err != nil {
		return nil, err
	}
	return &pgconn.Notification{Channel: thresholdsChannel}, nil
}

func (c *fakeNotifyConn) Ping(ctx context.Context) error {
	c.pings++
	if errors.Is(c.ping, errBlock) {
		<-ctx.Done()
		return ctx.Err()
	}
	return c.ping
}

func newListenThresholds() *thresholds {
	return &thresholds{changed: make(chan struct{}, 1), m: newMetrics(), log: slog.New(slog.DiscardHandler)}
}

// A notification reloads; a quiet spell that a ping answers keeps the
// connection; an error from the connection ends the wait with it.
func TestWaitNotificationsReloadsAndPings(t *testing.T) {
	th := newListenThresholds()
	broken := errors.New("connection reset")
	conn := &fakeNotifyConn{waits: []error{nil, errBlock, nil, broken}}
	err := th.waitNotifications(t.Context(), conn, 10*time.Millisecond, time.Second)
	if !errors.Is(err, broken) {
		t.Fatalf("waitNotifications() = %v, want %v", err, broken)
	}
	if got := testutil.ToFloat64(th.m.thresholdsNotified); got != 2 {
		t.Errorf("thresholds notified = %v, want 2", got)
	}
	if conn.pings != 1 {
		t.Errorf("pings = %d, want 1 (after the quiet spell)", conn.pings)
	}
	select {
	case <-th.changed:
	default:
		t.Error("no reload was asked for")
	}
}

// A server that stops answering (#140): the quiet spell's ping times out, so
// the connection is given up rather than waited on until TCP notices.
func TestWaitNotificationsGivesUpOnAFrozenServer(t *testing.T) {
	th := newListenThresholds()
	conn := &fakeNotifyConn{ping: errBlock}
	start := time.Now()
	err := th.waitNotifications(t.Context(), conn, 10*time.Millisecond, 20*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waitNotifications() = %v, want the ping's deadline exceeded", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("gave up after %s", took)
	}
}

// A ping that fails outright gives the connection up too.
func TestWaitNotificationsGivesUpOnAFailedPing(t *testing.T) {
	th := newListenThresholds()
	refused := errors.New("conn closed")
	conn := &fakeNotifyConn{ping: refused}
	if err := th.waitNotifications(t.Context(), conn, 10*time.Millisecond, time.Second); !errors.Is(err, refused) {
		t.Fatalf("waitNotifications() = %v, want %v", err, refused)
	}
}

// Cancelling ctx ends the wait with its error, not a ping.
func TestWaitNotificationsStopsWhenCancelled(t *testing.T) {
	th := newListenThresholds()
	conn := &fakeNotifyConn{}
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Millisecond, cancel)
	if err := th.waitNotifications(ctx, conn, time.Minute, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("waitNotifications() = %v, want context.Canceled", err)
	}
	if conn.pings != 0 {
		t.Errorf("pings = %d, want 0", conn.pings)
	}
}
