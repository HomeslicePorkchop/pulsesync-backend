package service

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

func TestRunPassesConfigAndStopsOnCancel(t *testing.T) {
	t.Setenv("LOG_LEVEL", "error")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := Run(ctx, "workers", func(ctx context.Context, cfg config.Config, _ *slog.Logger) error {
		if cfg.Service != "workers" {
			t.Errorf("cfg.Service = %q, want %q", cfg.Service, "workers")
		}
		<-ctx.Done()
		return nil
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
}

func TestRunReturnsRunFuncError(t *testing.T) {
	t.Setenv("LOG_LEVEL", "error")
	want := errors.New("boom")

	err := Run(context.Background(), "api", func(context.Context, config.Config, *slog.Logger) error {
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("Run() error = %v, want %v", err, want)
	}
}

func TestRunRejectsBadConfig(t *testing.T) {
	t.Setenv("LOG_LEVEL", "loud")

	called := false
	err := Run(context.Background(), "ingest", func(context.Context, config.Config, *slog.Logger) error {
		called = true
		return nil
	})
	if err == nil {
		t.Fatal("Run() error = nil, want config error")
	}
	if called {
		t.Error("RunFunc was called despite invalid config")
	}
}
