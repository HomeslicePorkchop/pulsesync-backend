// Package workers implements the stream workers: stateless consumers of the
// telemetry Kafka topic, in one consumer group, that keep each patient's
// sliding window of recent vitals in Redis. Because the windows live in
// Redis, any worker can pick up any partition, and restarting or scaling the
// workers loses no state.
package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/health"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

// Topic is the Kafka topic frames are consumed from.
const Topic = "telemetry"

const (
	// writeTimeout and commitTimeout bound one window write and one offset
	// commit. They run without the service's context, so shutdown never
	// abandons a batch half way; together with the metrics server's shutdown
	// they must fit in the compose stop_grace_period (20 s) with time left to
	// leave the group.
	writeTimeout  = 5 * time.Second
	commitTimeout = 5 * time.Second
	// maxBackoff caps the wait between retries of a failed write.
	maxBackoff = 5 * time.Second
	// backlogInterval is how often the consumer group's lag is measured. Every
	// instance reports the whole group's lag, so read it with max().
	backlogInterval = 5 * time.Second
	// maxAge is the oldest ingested_at accepted: Kafka's default retention,
	// which the telemetry topic uses, so nothing legitimately on the topic is
	// older.
	maxAge = 7 * 24 * time.Hour
)

// Healthcheck probes the running service's /healthz on WORKERS_METRICS_ADDR,
// for the container healthcheck.
func Healthcheck() error {
	return health.Check(env("WORKERS_METRICS_ADDR", ":9103"))
}

// Run is the stream workers' service.RunFunc.
func Run(ctx context.Context, _ config.Config, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	m := newMetrics()

	// go-redis logs through its own logger to stderr; send it through the
	// service's logger like the standard log package (docs/logging.md).
	redis.SetLogger(redisLogger{log})
	rdb := redis.NewClient(&redis.Options{
		Addr:                  cfg.RedisAddr,
		Password:              string(cfg.RedisPassword),
		ContextTimeoutEnabled: true,
		// One batch is written at a time.
		PoolSize: 2,
		// Skip CLIENT SETINFO and the maintenance notifications handshake,
		// which only Redis Enterprise and Cloud use.
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	defer func() { _ = rdb.Close() }()
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = rdb.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return fmt.Errorf("workers: redis: %w", err)
	}

	// A new group starts at the newest frame: windows (and the alerts built
	// on them) are about live vitals, and replaying days of telemetry would
	// raise stale alerts. Once the group has committed offsets, workers
	// resume from them, so no frame is skipped across restarts. After data
	// loss at a point the client can't locate, they rewind a minute (franz-go's
	// default) rather than re-reading the whole topic.
	kafka, err := kafkagroup.NewClient(cfg.KafkaBrokers, cfg.Group, Topic, kgo.NewOffset().AtEnd(), kgo.RewindOffset(time.Minute))
	if err != nil {
		return fmt.Errorf("workers: %w", err)
	}
	defer kafka.Close()
	pingCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	err = kafka.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("workers: kafka: %w", err)
	}

	ops := http.NewServeMux()
	ops.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
	ops.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	srv := &http.Server{Addr: cfg.MetricsAddr, Handler: ops, ReadHeaderTimeout: 5 * time.Second}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.MetricsAddr)
	if err != nil {
		return fmt.Errorf("workers: listen on %s: %w", cfg.MetricsAddr, err)
	}
	serveErr := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("workers: serve %s: %w", cfg.MetricsAddr, err)
		}
	}()

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go kafkagroup.MeasureLag(runCtx, kadm.NewClient(kafka), cfg.Group, backlogInterval, m.backlog.Set, m.backlogErrors.Inc)

	log.Info("consuming", slog.String("topic", Topic), slog.String("group", cfg.Group),
		slog.Int("batch_size", cfg.BatchSize), slog.Duration("window", cfg.Window), slog.String("metrics_addr", cfg.MetricsAddr))
	c := &consumer{kafka: kafka, add: NewWindows(rdb, cfg.Window).Add, batchSize: cfg.BatchSize, maxSkew: cfg.MaxSkew, now: time.Now, m: m, log: log}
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

// addFunc writes frames to their windows at the worker's time now and
// reports which were new and how many readings the cap dropped (see
// Windows.Add).
type addFunc func(ctx context.Context, frames []*pulsesyncv1.TelemetryFrame, now time.Time) (isNew []bool, capTrimmed int64, err error)

// consumer polls batches of frames, writes each batch to the windows and then
// commits its offsets.
type consumer struct {
	kafka     *kgo.Client
	add       addFunc
	batchSize int
	maxSkew   time.Duration
	now       func() time.Time
	m         *metrics
	log       *slog.Logger
}

// run consumes until ctx is cancelled. A batch is committed only once all of
// it is in the windows. At shutdown the batch in hand is finished and
// committed; if its write can't succeed before then, it's left uncommitted
// and delivered again after a restart, which adding to a window tolerates.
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
		frames := c.decode(records, now)
		if len(frames) > 0 && !c.write(ctx, frames, now) {
			return nil // shutting down; the batch is redelivered later
		}
		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
		if err := c.kafka.CommitRecords(commitCtx, records...); err != nil {
			// The batch is in the windows; it will be redelivered and
			// skipped as duplicates.
			c.log.Warn("commit offsets failed", slog.Any("error", err))
		}
		cancel()
		c.m.batchDuration.Observe(time.Since(start).Seconds())
		c.m.batchSize.Observe(float64(len(records)))
		c.kafka.AllowRebalance()
	}
}

// decode returns the batch's usable frames, counting the rest as invalid.
func (c *consumer) decode(records []*kgo.Record, now time.Time) []*pulsesyncv1.TelemetryFrame {
	frames := make([]*pulsesyncv1.TelemetryFrame, 0, len(records))
	for _, r := range records {
		f, reason := telemetry.Decode(r.Value, now, c.maxSkew, maxAge)
		if reason != "" {
			c.m.invalid.WithLabelValues(reason).Inc()
			continue
		}
		c.m.consumeDelay.Observe(now.Sub(f.GetIngestedAt().AsTime()).Seconds())
		frames = append(frames, f)
	}
	return frames
}

// write adds frames to the windows, retrying failures with backoff until it
// succeeds. It returns false only if ctx is cancelled first; while Redis is
// down, nothing is committed and the backlog grows.
func (c *consumer) write(ctx context.Context, frames []*pulsesyncv1.TelemetryFrame, now time.Time) bool {
	backoff := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
		isNew, capTrimmed, err := c.add(writeCtx, frames, now)
		cancel()
		if err == nil {
			c.m.capTrimmed.Add(float64(capTrimmed))
			for _, n := range isNew {
				if n {
					c.m.windowed.Inc()
				} else {
					c.m.duplicates.Inc()
				}
			}
			return true
		}
		c.m.redisErrors.Inc()
		c.log.Warn("window write failed; retrying", slog.Any("error", err), slog.Int("attempt", attempt), slog.Int("frames", len(frames)))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// redisLogger sends go-redis's log lines to the service's logger as message
// text, as the standard log package's are.
type redisLogger struct{ log *slog.Logger }

func (l redisLogger) Printf(ctx context.Context, format string, v ...any) {
	l.log.WarnContext(ctx, "redis: "+fmt.Sprintf(format, v...))
}
