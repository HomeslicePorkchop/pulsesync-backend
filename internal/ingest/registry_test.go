package ingest

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestRegistryKeepsPreviousCopyOnFailure(t *testing.T) {
	var calls atomic.Int32
	load := func(context.Context) (map[string]string, error) {
		switch calls.Add(1) {
		case 1:
			return map[string]string{"d1": "p1"}, nil
		case 2:
			return nil, errors.New("database down")
		default:
			return map[string]string{"d1": "p1", "d2": "p2"}, nil
		}
	}
	m := newMetrics()
	r, err := newRegistry(context.Background(), load, time.Hour, time.Now, m, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if p, ok := r.patientFor("d1"); !ok || p != "p1" {
		t.Fatalf("patientFor(d1) = %q, %v", p, ok)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.run(ctx, time.Millisecond)

	deadline := time.Now().Add(5 * time.Second)
	for calls.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if testutil.ToFloat64(m.registryErrors) < 1 {
		t.Error("the failed refresh wasn't counted")
	}
	for time.Now().Before(deadline) {
		if _, ok := r.patientFor("d2"); ok {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Error("the registry didn't pick up d2 after recovering")
}

func TestRegistryInitialLoadMustSucceed(t *testing.T) {
	load := func(context.Context) (map[string]string, error) { return nil, errors.New("no table") }
	if _, err := newRegistry(context.Background(), load, time.Hour, time.Now, newMetrics(), slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("newRegistry() error = nil, want error")
	}
}
