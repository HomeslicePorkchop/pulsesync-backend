// Package service provides the common entrypoint shared by every PulseSync
// binary: configuration, logging and signal-driven shutdown.
package service

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/logging"
)

// RunFunc is a service's main loop. It must return once ctx is cancelled.
type RunFunc func(ctx context.Context, cfg config.Config, log *slog.Logger) error

// Main loads configuration, sets up logging and runs fn until it returns or
// the process receives SIGINT or SIGTERM. It exits the process with a
// non-zero status if anything fails.
func Main(name string, fn RunFunc) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := Run(ctx, name, fn)
	stop()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		os.Exit(1)
	}
}

// Run is Main without signal handling or process exit, so it can be tested.
func Run(ctx context.Context, name string, fn RunFunc) error {
	cfg, err := config.Load(name)
	if err != nil {
		return err
	}

	log := logging.New(os.Stdout, name, cfg.LogLevel)
	log.Info("starting")

	if err := fn(ctx, cfg, log); err != nil {
		log.Error("stopped with error", slog.Any("error", err))
		return err
	}

	log.Info("stopped")
	return nil
}
