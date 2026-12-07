// Package persist implements the persist service: it consumes the telemetry
// Kafka topic in its own consumer group and stores every frame in
// TimescaleDB, in batches, and likewise every alert from the alerts topic,
// for the API's alert history (#39). It runs apart from the stream workers
// (#6) and the alert service, so a slow database or a backlog here never
// delays alerting.
package persist

import (
	"cmp"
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

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/health"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

// Topic is the Kafka topic frames are consumed from.
const Topic = "telemetry"

// AlertsTopic is the Kafka topic alerts are consumed from.
const AlertsTopic = "alerts"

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
func Run(ctx context.Context, common config.Config, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	m := newMetrics()

	poolCfg, err := pgxpool.ParseConfig(string(cfg.DatabaseURL))
	if err != nil {
		return fmt.Errorf("persist: database: %w", err)
	}
	// One insert per topic runs at a time; the third connection is for a
	// reconnect.
	poolCfg.MaxConns = 3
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
	// A new group starts from the oldest record Kafka still has, so nothing
	// produced before the first start is skipped.
	// After data loss it re-reads from the oldest record: storing is
	// idempotent, so that costs time but never duplicates a row.
	kafka, err := kafkagroup.NewClient(cfg.KafkaBrokers, cfg.Group, Topic, kgo.NewOffset().AtStart(), kgo.NewOffset().AtStart(), m.telemetry.groupErrors.Inc, auth...)
	if err != nil {
		return fmt.Errorf("persist: %w", err)
	}
	defer kafka.Close()
	alertsKafka, err := kafkagroup.NewClient(cfg.KafkaBrokers, cfg.AlertsGroup, AlertsTopic, kgo.NewOffset().AtStart(), kgo.NewOffset().AtStart(), m.alerts.groupErrors.Inc, auth...)
	if err != nil {
		return fmt.Errorf("persist: %w", err)
	}
	defer alertsKafka.Close()
	for _, cl := range []*kgo.Client{kafka, alertsKafka} {
		pingCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
		err = cl.Ping(pingCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("persist: kafka: %w", err)
		}
	}

	key := alertsig.NewKey(common.LogHashKey)
	if key == nil {
		log.Warn("LOG_HASH_KEY is not set; storing alerts without checking the workers signed them")
	} else {
		m.alertSignatures.Set(1)
	}
	frames := &consumer[*batch]{
		kafka: kafka, newBatch: func() *batch { return &batch{maxSkew: cfg.MaxSkew} }, insert: insertWith(pool),
		batchSize: cfg.BatchSize, now: time.Now, m: m.telemetry, log: log.With(slog.String("topic", Topic)),
	}
	alerts := &consumer[*alertBatch]{
		kafka: alertsKafka, newBatch: func() *alertBatch { return &alertBatch{maxSkew: cfg.MaxSkew, key: key} }, insert: insertAlertsWith(pool),
		batchSize: cfg.BatchSize, now: time.Now, m: m.alerts, log: log.With(slog.String("topic", AlertsTopic)),
	}
	ops := http.NewServeMux()
	ops.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
	ops.Handle("GET /healthz", healthz(cfg.UnhealthyAfter, frames, alerts))
	srv := service.OpsServer(cfg.MetricsAddr, ops)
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
	go kafkagroup.MeasureLag(runCtx, kadm.NewClient(kafka), cfg.Group, backlogInterval, m.telemetry.backlog.Set, m.telemetry.backlogErrors.Inc)
	go kafkagroup.MeasureLag(runCtx, kadm.NewClient(alertsKafka), cfg.AlertsGroup, backlogInterval, m.alerts.backlog.Set, m.alerts.backlogErrors.Inc)

	log.Info("consuming", slog.String("topics", Topic+","+AlertsTopic), slog.String("group", cfg.Group),
		slog.String("alerts_group", cfg.AlertsGroup), slog.Int("batch_size", cfg.BatchSize), slog.String("metrics_addr", cfg.MetricsAddr))
	// Both consumers run until the service stops; if one returns, the
	// other is stopped too.
	consumeErr := make(chan error, 2)
	go func() { consumeErr <- frames.run(runCtx) }()
	go func() { consumeErr <- alerts.run(runCtx) }()

	running := 2
	select {
	case err = <-consumeErr:
		running--
	case err = <-serveErr:
	}
	stop()
	for ; running > 0; running-- {
		err = errors.Join(err, <-consumeErr)
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if serr := srv.Shutdown(shutdownCtx); serr != nil {
		err = errors.Join(err, serr)
	}
	return err
}

// rows are a batch of one topic's records, held as columns for a single
// multi-row insert: *batch for frames, *alertBatch for alerts.
type rows[R any] interface {
	// add decodes and validates one record and appends it, or returns why
	// it can't be stored (a persist_*records_invalid_total reason).
	add(value []byte, now time.Time) string
	len() int
	// row returns a batch holding only row i.
	row(i int) R
}

// consumer polls batches of one topic's records, stores each batch and then
// commits its offsets.
type consumer[R rows[R]] struct {
	kafka     *kgo.Client
	newBatch  func() R
	insert    insertFunc[R]
	batchSize int
	now       func() time.Time
	m         *streamMetrics
	log       *slog.Logger
	// failingSince is when inserts started failing, by now, or nil while the
	// last one succeeded (#84). A time.Time, so it keeps the monotonic
	// reading and a wall clock step doesn't change how long they've failed.
	failingSince atomic.Pointer[time.Time]
}

// failing is a consumer whose inserts may be failing.
type failing interface {
	failingFor() time.Duration
}

// healthz serves /healthz: unhealthy (503) once any of consumers' inserts
// have kept failing for after, so the container healthcheck or an
// orchestrator notices a consumer stuck retrying while its backlog grows.
func healthz(after time.Duration, consumers ...failing) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		for _, c := range consumers {
			if c.failingFor() >= after {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusOK)
	}
}

// failingFor returns how long inserts have kept failing, or 0.
func (c *consumer[R]) failingFor() time.Duration {
	since := c.failingSince.Load()
	if since == nil {
		return 0
	}
	return c.now().Sub(*since)
}

// run consumes until ctx is cancelled. Records polled but not yet stored are
// left uncommitted, so they are delivered again after a restart; storing is
// idempotent, so that never duplicates a row.
func (c *consumer[R]) run(ctx context.Context) error {
	// Every poll, including the one interrupted by shutdown, blocks
	// rebalancing until it is released. Closing the client leaves the group,
	// which waits for that, so release it on every way out.
	defer c.kafka.AllowRebalance()
	for {
		fetches := c.kafka.PollRecords(ctx, c.batchSize)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		var fatal error
		fetches.EachError(func(topic string, partition int32, err error) {
			fatal = cmp.Or(fatal, kafkagroup.Fatal(err))
			c.log.Warn("fetch failed", slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
		})
		if fatal != nil {
			return fatal
		}
		records := fetches.Records()
		if len(records) == 0 {
			c.kafka.AllowRebalance()
			continue
		}

		start := time.Now()
		now := c.now()
		b := c.newBatch()
		for _, r := range records {
			if reason := b.add(r.Value, now); reason != "" {
				c.m.invalid.WithLabelValues(reason).Inc()
			}
		}
		if b.len() > 0 && !c.store(ctx, b) {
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
// which a retry can't fix, the records are inserted one at a time and only
// those it rejects are skipped, so one bad record can't stop the consumer.
func (c *consumer[R]) store(ctx context.Context, b R) bool {
	n, ok, dataErr := c.insertRetrying(ctx, b)
	switch {
	case !ok:
		return false
	case dataErr == nil:
		c.count(b, n)
		return true
	}
	c.log.Warn("batch rejected by the database; storing its records one at a time",
		slog.Any("error", dataErr), slog.Int("records", b.len()))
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
			c.log.Warn("record rejected by the database; skipped", slog.Any("error", dataErr))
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
func (c *consumer[R]) insertRetrying(ctx context.Context, b R) (inserted int64, ok bool, dataErr error) {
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
		c.log.Warn("insert failed; retrying", slog.Any("error", err), slog.Int("attempt", attempt), slog.Int("records", b.len()))
		select {
		case <-ctx.Done():
			return 0, false, nil
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

func (c *consumer[R]) count(b R, inserted int64) {
	c.m.inserted.Add(float64(inserted))
	c.m.duplicates.Add(float64(int64(b.len()) - inserted))
}
