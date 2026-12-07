// Package ingest implements the ingest service: an HTTP endpoint that
// validates device telemetry and produces it to the telemetry Kafka topic.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

// Topic is the Kafka topic frames are produced to.
const Topic = "telemetry"

const (
	// produceWait is how long a request waits for Kafka's acknowledgement
	// before replying 503. It is below the simulator's 5 s client timeout and
	// leaves room within the server's write timeout.
	produceWait = 4 * time.Second
	// producerLinger is how long a partition waits for more frames before
	// sending a batch.
	producerLinger = 2 * time.Millisecond
	// maxBufferedRecords bounds the frames waiting for Kafka. Beyond it,
	// requests get 503 at once instead of queueing behind an outage.
	maxBufferedRecords = 10_000
	// shutdownTimeout bounds how long in-flight requests get to finish, after
	// the drain. The compose stop_grace_period must be longer than both.
	shutdownTimeout = 10 * time.Second
)

// errProduceTimeout means Kafka didn't acknowledge a frame within
// produceWait. The frame may still be delivered later.
var errProduceTimeout = errors.New("ingest: no acknowledgement from Kafka in time")

// Run is the ingest service's service.RunFunc.
func Run(ctx context.Context, _ config.Config, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	m := newMetrics()

	poolCfg, err := pgxpool.ParseConfig(string(cfg.DatabaseURL))
	if err != nil {
		return fmt.Errorf("ingest: database: %w", err)
	}
	// Only the device registry's reload queries the database, one query at
	// a time; the second connection lets a reload start while a timed-out
	// one is still closing. Fixed, not pgx's default of one per CPU, so it
	// stays within its user's connection limit (#170).
	poolCfg.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("ingest: database: %w", err)
	}
	defer pool.Close()
	devices, err := newRegistry(ctx, loadDevices(pool), cfg.RegistryMaxAge, time.Now, m, log)
	if err != nil {
		return err
	}
	log.Info("device registry loaded", slog.Int("devices", devices.len()))

	auth, err := cfg.Kafka.Opts()
	if err != nil {
		return fmt.Errorf("ingest: %w", err)
	}
	kafka, err := newProducer(cfg.KafkaBrokers, auth...)
	if err != nil {
		return err
	}
	defer kafka.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = kafka.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("ingest: kafka: %w", err)
	}

	h := &handler{
		produce:    asyncProduce(kafka.TryProduce, produceWait),
		gatewayKey: cfg.GatewayKey,
		devices:    devices,
		maxSkew:    cfg.MaxSkew,
		// The next reload is at most this far off.
		staleRetryAfter: cfg.RegistryRefresh,
		now:             time.Now,
		m:               m,
		log:             log,
		failures:        &failureLog{log: log, every: 10 * time.Second},
	}
	api := http.NewServeMux()
	api.Handle("/v1/telemetry", h)
	// Kong's health checks probe this one, on the port it proxies to: it
	// fails while ingest drains, so Kong stops sending here first.
	var draining atomic.Bool
	api.HandleFunc("GET /healthz", healthz(&draining))
	ops := http.NewServeMux()
	ops.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
	ops.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	// Bind both ports first, so a port in use fails startup before anything
	// reports that the service is listening.
	servers := []*http.Server{newServer(cfg.Addr, api), newServer(cfg.MetricsAddr, ops)}
	listeners := make([]net.Listener, 0, len(servers))
	for _, s := range servers {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.Addr)
		if err != nil {
			for _, l := range listeners {
				_ = l.Close()
			}
			return fmt.Errorf("ingest: listen on %s: %w", s.Addr, err)
		}
		listeners = append(listeners, ln)
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go devices.run(runCtx, cfg.RegistryRefresh)

	errs := make(chan error, len(servers))
	for i, s := range servers {
		go func() {
			if err := s.Serve(listeners[i]); !errors.Is(err, http.ErrServerClosed) {
				errs <- fmt.Errorf("ingest: serve %s: %w", s.Addr, err)
			}
		}()
	}
	log.Info("listening", slog.String("addr", cfg.Addr), slog.String("metrics_addr", cfg.MetricsAddr))

	select {
	case <-ctx.Done():
		// Told to stop: keep serving while Kong takes this instance out of
		// its rotation (Config.Drain), so no request reaches a connection
		// that Shutdown closes below.
		if cfg.Drain > 0 {
			draining.Store(true)
			log.Info("draining", slog.Duration("for", cfg.Drain))
			select {
			case <-time.After(cfg.Drain):
			case err = <-errs:
			}
		}
	case err = <-errs:
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	for _, s := range servers {
		if serr := s.Shutdown(shutdownCtx); serr != nil {
			err = errors.Join(err, serr)
		}
	}
	return err
}

// tryProduceFunc is kgo.Client.TryProduce.
type tryProduceFunc func(ctx context.Context, r *kgo.Record, promise func(*kgo.Record, error))

// asyncProduce returns a produceFunc that waits at most wait for Kafka's
// acknowledgement. franz-go is never given the request's context: it cancels
// a whole buffered batch when the context of the batch's first record is
// cancelled, so one client disconnecting would fail other devices' frames.
// And with idempotent writes, a record that was sent but not answered can't
// be failed by any timeout, so the wait is enforced here. A frame that times
// out may still be delivered later; storage deduplicates on
// (device_id, seq, sent_at).
func asyncProduce(try tryProduceFunc, wait time.Duration) produceFunc {
	return func(ctx context.Context, key, value []byte) error {
		done := make(chan error, 1)
		try(context.WithoutCancel(ctx), &kgo.Record{Key: key, Value: value}, func(_ *kgo.Record, err error) {
			done <- err
		})
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case err := <-done:
			return err
		case <-t.C:
			return errProduceTimeout
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// newProducer configures the Kafka client. acks=all and idempotence are
// franz-go's defaults but are spelled out because the design depends on them:
// a frame is acknowledged only once every in-sync replica has it, and retries
// can't duplicate or reorder a device's frames. Records are keyed by device
// ID, so the default partitioner keeps each device's frames in order on one
// partition. A short linger batches concurrent requests without adding
// noticeable latency. auth are the kafkaauth options.
func newProducer(brokers []string, auth ...kgo.Opt) (*kgo.Client, error) {
	cl, err := kgo.NewClient(append(slices.Clip(auth),
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(Topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(producerLinger),
		kgo.MaxBufferedRecords(maxBufferedRecords),
		// Drop records that can safely be failed (not yet sent, or answered)
		// once they're older than the request's wait, so they don't fill the
		// buffer during an outage. A batch times out with its first record,
		// and failing one record fails every record buffered for its
		// partition, so after a stall of more than produceWait, frames that
		// arrived just before may get 503 early. The linger is added, as
		// franz-go recommends, so a record isn't timed out while lingering.
		kgo.RecordDeliveryTimeout(produceWait+producerLinger),
	)...)
	if err != nil {
		return nil, fmt.Errorf("ingest: kafka client: %w", err)
	}
	return cl, nil
}

// healthz answers Kong's health checks: 200, or 503 while draining.
func healthz(draining *atomic.Bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if draining.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// newServer returns a server whose timeouts fit a request: up to 5 s to read
// the (at most 4 KiB) body, then up to produceWait for Kafka, within the 10 s
// write timeout.
func newServer(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    8 << 10,
	}
}
