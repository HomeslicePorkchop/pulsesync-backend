// Package service provides the common entrypoint shared by every PulseSync
// binary: configuration, logging and signal-driven shutdown.
package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/logging"
)

// RunFunc is a service's main loop. It must return once ctx is cancelled.
// Returning nil or ctx.Err() after cancellation counts as a clean shutdown.
// Framework shutdown sentinels that don't wrap context.Canceled, such as
// http.ErrServerClosed, must be translated to nil.
type RunFunc func(ctx context.Context, cfg config.Config, log *slog.Logger) error

// Main loads configuration, sets up logging and runs fn until it returns or
// the process receives SIGINT or SIGTERM. A second signal during shutdown
// kills the process. It exits the process with a non-zero status if anything
// fails.
func Main(name string, fn RunFunc) {
	// Handle the second signal ourselves so a forced quit prints a message and
	// exits 1, rather than going through the runtime's default-terminate path
	// (exit 128+sig). Buffer 2 so neither signal is dropped if both arrive
	// before the goroutine runs.
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, os.Interrupt, syscall.SIGTERM)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		select {
		case <-sigs:
			cancel()
		case <-done:
			return
		}
		select {
		case <-sigs:
			fmt.Fprintf(os.Stderr, "%s: forced exit\n", name)
			os.Exit(1)
		case <-done:
		}
	}()

	err := Run(ctx, name, fn)
	close(done)
	signal.Stop(sigs)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "%s: %v\n", name, err)
		os.Exit(1)
	}
}

// Run is Main without signal handling or process exit, so it can be tested.
// It logs to stdout.
func Run(ctx context.Context, name string, fn RunFunc) error {
	return run(ctx, os.Stdout, name, fn)
}

func run(ctx context.Context, w io.Writer, name string, fn RunFunc) error {
	cfg, err := config.Load(name)
	if err != nil {
		return err
	}

	log := logging.New(w, name, cfg.LogLevel, cfg.LogHashKey)
	// Route slog's default logger and the standard log package (used by many
	// libraries) through the same redacting handler.
	slog.SetDefault(log)
	log.Info("starting")

	if err := fn(ctx, cfg, log); err != nil && !isShutdown(ctx, err) {
		log.Error("stopped with error", slog.Any("error", err))
		return err
	}

	log.Info("stopped")
	return nil
}

// isShutdown reports whether err is just ctx's own cancellation surfacing
// from the RunFunc, i.e. a normal shutdown rather than a failure. Only a
// single-error wrap chain qualifies: an errors.Join or multi-%w error may
// carry a real failure alongside the cancellation, so it is reported.
func isShutdown(ctx context.Context, err error) bool {
	if ctx.Err() == nil {
		return false
	}
	for ; err != nil; err = errors.Unwrap(err) {
		if err == context.Canceled { //nolint:errorlint // walking the chain by hand on purpose
			return true
		}
	}
	return false
}
