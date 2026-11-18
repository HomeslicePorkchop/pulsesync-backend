package alerts

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// fakePurger answers each Purge with the next of results, then 0.
type fakePurger struct {
	mu      sync.Mutex
	results []error
	calls   int
}

func (f *fakePurger) Purge(context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if len(f.results) > 0 {
		err := f.results[0]
		f.results = f.results[1:]
		if err != nil {
			return 0, err
		}
		return 3, nil
	}
	return 0, nil
}

func (f *fakePurger) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// TestPurgeStaleTokensRunsAtOnceAndEveryInterval checks the purge runs at
// startup, counts what it deletes, and keeps going after a failure (#42).
func TestPurgeStaleTokensRunsAtOnceAndEveryInterval(t *testing.T) {
	p := &fakePurger{results: []error{errors.New("database down"), nil}}
	m := newMetrics()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { purgeStaleTokens(ctx, p, 10*time.Millisecond, m, slog.New(slog.DiscardHandler)); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for p.count() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	if p.count() < 3 {
		t.Fatalf("Purge called %d times, want it run at once and again each interval", p.count())
	}
	if got := testutil.ToFloat64(m.stepErrors.WithLabelValues("token purge")); got != 1 {
		t.Errorf("token purge errors = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.tokensPurged); got != 3 {
		t.Errorf("alerts_tokens_purged_total = %v, want 3 after the failure", got)
	}
}

// TestPurgeStaleTokensStopsWithItsContext checks shutdown ends the loop.
func TestPurgeStaleTokensStopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		purgeStaleTokens(ctx, &fakePurger{}, time.Hour, newMetrics(), slog.New(slog.DiscardHandler))
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("purgeStaleTokens didn't return after its context was cancelled")
	}
}
