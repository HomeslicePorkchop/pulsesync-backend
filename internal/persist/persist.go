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
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/health"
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
	// backlogInterval is how often the consumer group's lag is measured.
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

	// A new group starts from the oldest frame Kafka still has, so nothing
	// produced before the first start is skipped.
	kafka, err := newConsumerClient(cfg.KafkaBrokers, cfg.Group, kgo.NewOffset().AtStart())
	if err != nil {
		return err
	}
	defer kafka.Close()
	pingCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	err = kafka.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("persist: kafka: %w", err)
	}

	ops := http.NewServeMux()
	ops.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
	ops.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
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
	go measureBacklog(runCtx, kadm.NewClient(kafka), cfg.Group, m)

	log.Info("consuming", slog.String("topic", Topic), slog.String("group", cfg.Group),
		slog.Int("batch_size", cfg.BatchSize), slog.String("metrics_addr", cfg.MetricsAddr))
	c := &consumer{kafka: kafka, insert: insertWith(pool), batchSize: cfg.BatchSize, maxSkew: cfg.MaxSkew, now: time.Now, m: m, log: log}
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

// newConsumerClient returns a Kafka client in the consumer group, starting
// at reset if the group has no committed offsets. Offsets are committed only
// after a batch is stored (at-least-once), and partitions aren't reassigned
// while a batch is in flight, so a rebalance can't commit frames that weren't
// stored.
func newConsumerClient(brokers []string, group string, reset kgo.Offset) (*kgo.Client, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(Topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.ConsumeResetOffset(reset),
		// After an instance crashes, its partitions wait this long before
		// another instance takes them, and a new instance can't join (or shut
		// down cleanly) until then. The default is 45 s; #14 tunes this for
		// the stream workers.
		kgo.SessionTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("persist: kafka client: %w", err)
	}
	return cl, nil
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
			return n, true, nil
		case isDataError(err):
			return 0, true, err
		}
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

// measureBacklog sets the backlog gauge to the consumer group's lag every
// backlogInterval until ctx is cancelled. Every instance reports the whole
// group's lag, so with several instances read it with max(), not sum(). A
// measurement with any partition's offsets missing is counted as an error and
// leaves the gauge as it was, rather than reporting a lag that's too low.
func measureBacklog(ctx context.Context, adm *kadm.Client, group string, m *metrics) {
	t := time.NewTicker(backlogInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		lagCtx, cancel := context.WithTimeout(ctx, backlogInterval)
		lags, err := adm.Lag(lagCtx, group)
		cancel()
		partial := false
		lags.Each(func(l kadm.DescribedGroupLag) {
			for _, partitions := range l.Lag {
				for _, p := range partitions {
					if p.Err != nil {
						partial = true
					}
				}
			}
		})
		if err != nil || lags.Error() != nil || partial {
			if ctx.Err() == nil {
				m.backlogErrors.Inc()
			}
			continue
		}
		lags.Each(func(l kadm.DescribedGroupLag) { m.backlog.Set(float64(l.Lag.Total())) })
	}
}
