package service

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

// isolateDefaultLogger restores slog's default logger and the log package's
// output after the test, since run replaces both through slog.SetDefault.
func isolateDefaultLogger(t *testing.T) {
	t.Helper()
	prev, prevOut, prevFlags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(prev)
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	})
}

func TestRunPassesConfigAndStopsOnCancel(t *testing.T) {
	isolateDefaultLogger(t)
	t.Setenv("LOG_LEVEL", "info")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var buf bytes.Buffer
	called := false
	err := run(ctx, &buf, "workers", func(ctx context.Context, cfg config.Config, _ *slog.Logger) error {
		called = true
		if cfg.Service != "workers" {
			t.Errorf("cfg.Service = %q, want %q", cfg.Service, "workers")
		}
		<-ctx.Done()
		return nil
	})
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
	if !called {
		t.Fatal("RunFunc was not called")
	}
	for _, msg := range []string{`"msg":"starting"`, `"msg":"stopped"`} {
		if !strings.Contains(buf.String(), msg) {
			t.Errorf("log output missing %s: %q", msg, buf.String())
		}
	}
}

func TestRunTreatsCancellationErrorAsCleanStop(t *testing.T) {
	isolateDefaultLogger(t)
	t.Setenv("LOG_LEVEL", "info")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var buf bytes.Buffer
	err := run(ctx, &buf, "alerts", func(ctx context.Context, _ config.Config, _ *slog.Logger) error {
		<-ctx.Done()
		return fmt.Errorf("consumer loop: %w", ctx.Err())
	})
	if err != nil {
		t.Fatalf("run() error = %v, want nil", err)
	}
	if strings.Contains(buf.String(), "stopped with error") {
		t.Errorf("clean shutdown logged as error: %q", buf.String())
	}
	if !strings.Contains(buf.String(), `"msg":"stopped"`) {
		t.Errorf("log output missing stopped record: %q", buf.String())
	}
}

func TestRunReportsFailureJoinedWithCancellation(t *testing.T) {
	isolateDefaultLogger(t)
	t.Setenv("LOG_LEVEL", "error")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	flushErr := errors.New("flush failed")

	err := run(ctx, &bytes.Buffer{}, "workers", func(ctx context.Context, _ config.Config, _ *slog.Logger) error {
		<-ctx.Done()
		return errors.Join(ctx.Err(), flushErr)
	})
	if !errors.Is(err, flushErr) {
		t.Fatalf("run() error = %v, want it to include %v", err, flushErr)
	}
}

// TestMainForceQuitsOnSecondSignal runs Main in a child process with a
// RunFunc that ignores cancellation, then sends SIGTERM twice.
func TestMainForceQuitsOnSecondSignal(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("SIGTERM cannot be sent on Windows")
	}
	if os.Getenv("SERVICE_TEST_HELPER") == "hang" {
		Main("hang", func(context.Context, config.Config, *slog.Logger) error {
			fmt.Println("ready")
			select {}
		})
		return
	}

	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestMainForceQuitsOnSecondSignal$") //nolint:gosec // re-runs this test binary
	cmd.Env = append(os.Environ(), "SERVICE_TEST_HELPER=hang", "LOG_LEVEL=error")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatalf("helper did not start: %q, %v", line, err)
	}

	for range 2 {
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
	}

	waitErr := make(chan error, 1)
	go func() { waitErr <- cmd.Wait() }()
	select {
	case err := <-waitErr:
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
			t.Fatalf("helper exit = %v, want exit status 1", err)
		}
		if !strings.Contains(stderr.String(), "forced exit") {
			t.Errorf("stderr missing forced exit message: %q", stderr.String())
		}
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatal("helper did not exit after second SIGTERM")
	}
}

func TestRunReturnsRunFuncError(t *testing.T) {
	isolateDefaultLogger(t)
	t.Setenv("LOG_LEVEL", "info")
	want := errors.New("boom")

	var buf bytes.Buffer
	err := run(context.Background(), &buf, "api", func(context.Context, config.Config, *slog.Logger) error {
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("run() error = %v, want %v", err, want)
	}
	if !strings.Contains(buf.String(), "stopped with error") {
		t.Errorf("log output missing error record: %q", buf.String())
	}
}

func TestRunReportsCanceledWithoutShutdown(t *testing.T) {
	isolateDefaultLogger(t)
	t.Setenv("LOG_LEVEL", "error")

	// context.Canceled from somewhere other than our own ctx is a real failure.
	var buf bytes.Buffer
	err := run(context.Background(), &buf, "ingest", func(context.Context, config.Config, *slog.Logger) error {
		return context.Canceled
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("run() error = %v, want context.Canceled", err)
	}
}

func TestRunRejectsBadConfig(t *testing.T) {
	isolateDefaultLogger(t)
	t.Setenv("LOG_LEVEL", "loud")

	called := false
	err := run(context.Background(), &bytes.Buffer{}, "ingest", func(context.Context, config.Config, *slog.Logger) error {
		called = true
		return nil
	})
	if err == nil {
		t.Fatal("run() error = nil, want config error")
	}
	if called {
		t.Error("RunFunc was called despite invalid config")
	}
}

func TestRunMakesDefaultLoggerRedact(t *testing.T) {
	isolateDefaultLogger(t)
	t.Setenv("LOG_LEVEL", "info")
	var buf bytes.Buffer
	err := run(context.Background(), &buf, "ingest", func(context.Context, config.Config, *slog.Logger) error {
		slog.Info("via default logger", slog.String("api_key", "CANARY"))
		return nil
	})
	if err != nil {
		t.Fatalf("run() error = %v", err)
	}
	if strings.Contains(buf.String(), "CANARY") || !strings.Contains(buf.String(), "via default logger") {
		t.Errorf("default logger should write through the redacting handler: %s", buf.String())
	}
}
