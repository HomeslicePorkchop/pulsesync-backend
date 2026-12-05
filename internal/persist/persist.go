// Package persist implements the persist service: it consumes the telemetry
// Kafka topic in its own consumer group and stores every frame in
// TimescaleDB, in batches. It runs apart from the stream workers (#6), so a
// slow database or a backlog here never delays alerting.
package persist

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/health"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
)

// Topic is the Kafka topic frames are consumed from.
const Topic = "telemetry"

const (
	// insertTimeout and commitTimeout bound one insert attempt and one offset
	// commit. They run without the service's context, so shutdown never
	// abandons a write half way; together with the metrics server's shutdown
	// they must fit in the compose stop_grace_period (30 s).
	insertTimeout = 10 * time.Second
	commitTimeout = 5 * time.Second
	// maxBackoff caps the wait between retries of a failed insert.
	maxBackoff = 5 * time.Second
	// backlogInterval is how often the consumer group's lag is measured. Every
	// instance reports the whole group's lag, so read it with max().
	backlogInterval = 5 * time.Second
)

// Healthcheck probes the running service's /healthz on PERSIST_METRICS_ADDR,
// for the container healthcheck.
func Healthcheck() error {
	return health.Check(env("PERSIST_METRICS_ADDR", ":9102"))
}

// Run is the persist service's service.RunFunc.
func Run(ctx context.Context, _ config.Config, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	m := newMetrics()

	poolCfg, err := pgxpool.ParseConfig(string(cfg.DatabaseURL))
	if err != nil {
		return fmt.Errorf("persist: database: %w", err)
	}
	// One insert runs at a time; the second connection is for a reconnect.
	poolCfg.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("persist: database: %w", err)
	}
	defer pool.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = pool.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("persist: database: %w", err)
	}

	auth, err := cfg.Kafka.Opts()
	if err != nil {
		return fmt.Errorf("persist: %w", err)
	}
	// A new group starts from the oldest frame Kafka still has, so nothing
	// produced before the first start is skipped.
	// After data loss it re-reads from the oldest frame: storing is
	// idempotent, so that costs time but never duplicates a row.
	kafka, err := kafkagroup.NewClient(cfg.KafkaBrokers, cfg.Group, Topic, kgo.NewOffset().AtStart(), kgo.NewOffset().AtStart(), auth...)
	if err != nil {
		return fmt.Errorf("persist: %w", err)
	}
	defer kafka.Close()
	pingCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	err = kafka.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("persist: kafka: %w", err)
	}

	c := &consumer{kafka: kafka, insert: insertWith(pool), batchSize: cfg.BatchSize, maxSkew: cfg.MaxSkew, now: time.Now, m: m, log: log}
	ops := http.NewServeMux()
	ops.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
	ops.Handle("GET /healthz", healthz(c, cfg.UnhealthyAfter))
	srv := &http.Server{Addr: cfg.MetricsAddr, Handler: ops, ReadHeaderTimeout: 5 * time.Second}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.MetricsAddr)
	if err != nil {
		return fmt.Errorf("persist: listen on %s: %w", cfg.MetricsAddr, err)
	}
	serveErr := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("persist: serve %s: %w", cfg.MetricsAddr, err)
		}
	}()

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go kafkagroup.MeasureLag(runCtx, kadm.NewClient(kafka), cfg.Group, backlogInterval, m.backlog.Set, m.backlogErrors.Inc)

	log.Info("consuming", slog.String("topic", Topic), slog.String("group", cfg.Group),
		slog.Int("batch_size", cfg.BatchSize), slog.String("metrics_addr", cfg.MetricsAddr))
	consumeErr := make(chan error, 1)
	go func() { consumeErr <- c.run(runCtx) }()

	select {
	case err = <-consumeErr:
	case err = <-serveErr:
		stop()
		err = errors.Join(err, <-consumeErr)
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if serr := srv.Shutdown(shutdownCtx); serr != nil {
		err = errors.Join(err, serr)
	}
	return err
}

// consumer polls batches of frames, stores each batch and then commits its
// offsets.
type consumer struct {
	kafka     *kgo.Client
	insert    insertFunc
	batchSize int
	maxSkew   time.Duration
	now       func() time.Time
	m         *metrics
	log       *slog.Logger
	// failingSince is when inserts started failing, by now, or nil while the
	// last one succeeded (#84). A time.Time, so it keeps the monotonic
	// reading and a wall clock step doesn't change how long they've failed.
	failingSince atomic.Pointer[time.Time]
}

// healthz serves /healthz: unhealthy (503) once inserts have kept failing for
// after, so the container healthcheck or an orchestrator notices a consumer
// stuck retrying while the backlog grows.
func healthz(c *consumer, after time.Duration) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if c.failingFor() >= after {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// failingFor returns how long inserts have kept failing, or 0.
func (c *consumer) failingFor() time.Duration {
	since := c.failingSince.Load()
	if since == nil {
		return 0
	}
	return c.now().Sub(*since)
}

// run consumes until ctx is cancelled. Frames polled but not yet stored are
// left uncommitted, so they are delivered again after a restart; storing is
// idempotent, so that never duplicates a row.
func (c *consumer) run(ctx context.Context) error {
	// Every poll, including the one interrupted by shutdown, blocks
	// rebalancing until it is released. Closing the client leaves the group,
	// which waits for that, so release it on every way out.
	defer c.kafka.AllowRebalance()
	for {
		fetches := c.kafka.PollRecords(ctx, c.batchSize)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.log.Warn("fetch failed", slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
		})
		records := fetches.Records()
		if len(records) == 0 {
			c.kafka.AllowRebalance()
			continue
		}

		start := time.Now()
		now := c.now()
		var b batch
		for _, r := range records {
			if reason := b.add(r.Value, now, c.maxSkew); reason != "" {
				c.m.invalid.WithLabelValues(reason).Inc()
			}
		}
		if b.len() > 0 && !c.store(ctx, &b) {
			return nil // shutting down; the batch is redelivered later
		}
		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		if err := c.kafka.CommitRecords(commitCtx, records...); err != nil {
			// The batch is stored; it will be redelivered and skipped as
			// duplicates.
			c.log.Warn("commit offsets failed", slog.Any("error", err))
		}
		cancel()
		c.m.batchDuration.Observe(time.Since(start).Seconds())
		c.m.batchSize.Observe(float64(len(records)))
		c.kafka.AllowRebalance()
	}
}

// store inserts the batch. It returns false only if ctx is cancelled before
// the batch could be stored; while the database is down, nothing is
// committed and the backlog grows. If the database rejects the batch's data,
// which a retry can't fix, the frames are inserted one at a time and only
// those it rejects are skipped, so one bad record can't stop the consumer.
func (c *consumer) store(ctx context.Context, b *batch) bool {
	n, ok, dataErr := c.insertRetrying(ctx, b)
	switch {
	case !ok:
		return false
	case dataErr == nil:
		c.count(b, n)
		return true
	}
	c.log.Warn("batch rejected by the database; storing its frames one at a time",
		slog.Any("error", dataErr), slog.Int("frames", b.len()))
	for i := range b.len() {
		if ctx.Err() != nil {
			// Shutting down: the batch is redelivered, and rows already
			// stored are skipped then as duplicates.
			return false
		}
		row := b.row(i)
		n, ok, dataErr := c.insertRetrying(ctx, row)
		switch {
		case !ok:
			return false
		case dataErr != nil:
			c.m.invalid.WithLabelValues(reasonRejectedByDatabase).Inc()
			c.log.Warn("frame rejected by the database; skipped", slog.Any("error", dataErr))
		default:
			c.count(row, n)
		}
	}
	return true
}

// insertRetrying inserts b, retrying any failure that isn't a data error
// with backoff until it succeeds. It returns the rows inserted, or the data
// error if the database rejected the rows, and ok=false if ctx was cancelled
// first.
func (c *consumer) insertRetrying(ctx context.Context, b *batch) (inserted int64, ok bool, dataErr error) {
	backoff := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		insertCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), insertTimeout)
		n, err := c.insert(insertCtx, b)
		cancel()
		switch {
		case err == nil:
			c.failingSince.Store(nil)
			return n, true, nil
		case isDataError(err):
			// The database answered: it isn't down.
			c.failingSince.Store(nil)
			return 0, true, err
		}
		failedAt := c.now()
		c.failingSince.CompareAndSwap(nil, &failedAt)
		c.m.insertErrors.Inc()
		c.log.Warn("insert failed; retrying", slog.Any("error", err), slog.Int("attempt", attempt), slog.Int("frames", b.len()))
		select {
		case <-ctx.Done():
			return 0, false, nil
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

func (c *consumer) count(b *batch, inserted int64) {
	c.m.inserted.Add(float64(inserted))
	c.m.duplicates.Add(float64(int64(b.len()) - inserted))
}
