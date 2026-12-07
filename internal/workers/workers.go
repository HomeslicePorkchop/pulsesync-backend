// Package workers implements the stream workers: stateless consumers of the
// telemetry Kafka topic, in one consumer group, that keep each patient's
// sliding window of recent vitals in Redis and evaluate every frame against
// the patient's alert thresholds (the rules engine), publishing alerts to the
// alerts topic. They also flag devices that stop sending (the heartbeat
// detector, see heartbeat.go). Because the windows, open alert conditions
// and devices' last frames live in Redis, any worker can pick up any
// partition, and restarting or scaling the workers loses no state.
package workers

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/health"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

// Topic is the Kafka topic frames are consumed from.
const Topic = "telemetry"

// AlertsTopic is the Kafka topic alerts are published to, for the alert
// service (#10).
const AlertsTopic = "alerts"

// ClearsTopic is the Kafka topic AlertCleared messages are published to, for
// the API's live feed (#36). It's apart from AlertsTopic so the alert
// service never mistakes one for an alert.
const ClearsTopic = "alert-clears"

const (
	// stepTimeout bounds one attempt at a window write, heartbeat write, rule
	// evaluation or alert publish, markSentTimeout one at marking alerts sent
	// or reconnects announced, and commitTimeout one offset commit. They run
	// without the service's context, so shutdown never abandons a batch half
	// way; all six steps, the replica check (replicaCheckTimeout), a commit
	// and the metrics server's shutdown (35.5 s) must fit in the compose
	// stop_grace_period (45 s) with time left to leave the group.
	stepTimeout     = 5 * time.Second
	markSentTimeout = 2 * time.Second
	commitTimeout   = 5 * time.Second
	// claimTakeOver is how long an alert may stay claimed but unpublished
	// before a later breach replaces it: three publish attempts. A condition
	// the closer took but didn't finish closing is taken again after it too.
	claimTakeOver = 3 * stepTimeout
	// closeInterval is how often the closer looks for conditions to close,
	// and closeBatch the most it closes at a time.
	closeInterval = 250 * time.Millisecond
	closeBatch    = 100
	// maxBackoff caps the wait between retries of a failed step.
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
func Run(ctx context.Context, common config.Config, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	m := newMetrics()

	// go-redis logs through its own logger to stderr; send it through the
	// service's logger like the standard log package (docs/logging.md).
	redis.SetLogger(redisLogger{log})
	// One batch is written at a time, alongside the closer and the heartbeat
	// sweep.
	rdb := cfg.Redis.NewClient(4)
	defer func() { _ = rdb.Close() }()
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = rdb.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return fmt.Errorf("workers: redis: %w", err)
	}

	poolCfg, err := pgxpool.ParseConfig(string(cfg.DatabaseURL))
	if err != nil {
		return fmt.Errorf("workers: database: %w", err)
	}
	// One connection reloads the thresholds. The one listening for changes
	// is opened on its own from the same settings (see listenOnce), so the
	// workers hold two connections in all.
	poolCfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("workers: database: %w", err)
	}
	defer pool.Close()
	// The database isn't pinged: while it's down, the workers start from the
	// thresholds cached in Redis (#84).
	cache := rulesCache{rdb: rdb}
	th, err := newThresholds(ctx, loadRules(readThresholds(pool), cache.save, cfg.Window, log), cachedRules(cache.load, cfg.ThresholdsCacheMaxAge, time.Now, cfg.Window, log), m, log)
	if err != nil {
		return err
	}

	auth, err := cfg.Kafka.Opts()
	if err != nil {
		return fmt.Errorf("workers: %w", err)
	}
	// A new group starts at the newest frame: windows (and the alerts built
	// on them) are about live vitals, and replaying days of telemetry would
	// raise stale alerts. Once the group has committed offsets, workers
	// resume from them, so no frame is skipped across restarts. After data
	// loss at a point the client can't locate, they rewind a minute (franz-go's
	// default) rather than re-reading the whole topic.
	kafka, err := kafkagroup.NewClient(cfg.KafkaBrokers, cfg.Group, Topic, kgo.NewOffset().AtEnd(), kgo.RewindOffset(time.Minute), m.groupErrors.Inc, auth...)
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
	srv := service.OpsServer(cfg.MetricsAddr, ops)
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
	adm := kadm.NewClient(kafka)
	go kafkagroup.MeasureLag(runCtx, adm, cfg.Group, backlogInterval, m.backlog.Set, m.backlogErrors.Inc)
	caught := newCaughtUp(adm, cfg.Group, cfg.HeartbeatMaxLag, m, log)
	go th.run(runCtx, cfg.ThresholdsRefresh)
	go th.listen(runCtx, pool)

	log.Info("consuming", slog.String("topic", Topic), slog.String("group", cfg.Group),
		slog.Int("batch_size", cfg.BatchSize), slog.Duration("window", cfg.Window), slog.Int("rules", th.rules.Load().len()),
		slog.Duration("heartbeat_timeout", cfg.HeartbeatTimeout), slog.String("metrics_addr", cfg.MetricsAddr))
	windows := NewWindows(rdb, cfg.Window)
	devices := NewDevices(rdb, cfg.HeartbeatTimeout, log)
	ids := newAlertIDs(common.LogHashKey)
	c := &consumer{
		kafka: kafka,
		add:   windows.Add,
		rules: &rules{
			thresholds: th, read: windows.readMany, claim: windows.claimConditions,
			ids: ids,
			policy: claimPolicy{
				clearAfter: cfg.AlertClearAfter, takeOver: claimTakeOver, renotify: cfg.AlertRenotify,
			},
			maxAge: cfg.AlertMaxAge, now: time.Now, m: m,
		},
		heartbeats: &heartbeats{seen: devices.seen, done: devices.done, ids: ids},
		publish:    publishTo(alertsig.NewKey(common.LogHashKey), kafka.ProduceSync),
		markSent:   windows.markSent,
		batchSize:  cfg.BatchSize, maxSkew: cfg.MaxSkew, stepTimeout: stepTimeout, now: time.Now, m: m, log: log,
	}
	if cfg.Redis.Replicated() {
		seedCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		b, err := newReplicaBarrier(seedCtx, rdb)
		cancel()
		if err != nil {
			return fmt.Errorf("workers: redis: %w", err)
		}
		c.replica = b.check
	}
	consumeErr := make(chan error, 1)
	go func() { consumeErr <- c.run(runCtx) }()
	cl := &closer{
		take: windows.takeDue, publish: c.publish, markClosed: windows.markClosed,
		takeOver: claimTakeOver, batch: closeBatch, stepTimeout: stepTimeout, m: m, log: log,
	}
	sw := &sweeper{
		take: devices.takeDue, upTo: caught.upTo, publish: c.publish, markDown: devices.markDown, ids: ids,
		timeout: cfg.HeartbeatTimeout, renotify: cfg.AlertRenotify, takeOver: sweepTakeOver,
		batch: sweepBatch, stepTimeout: stepTimeout, now: time.Now, m: m, log: log,
	}
	closed := make(chan struct{})
	swept := make(chan struct{})
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		caught.run(runCtx, caughtUpInterval)
	}()
	go func() {
		defer close(closed)
		cl.run(runCtx, closeInterval)
	}()
	go func() {
		defer close(swept)
		sw.run(runCtx, cfg.HeartbeatInterval)
	}()

	select {
	case err = <-consumeErr:
	case err = <-serveErr:
		stop()
		err = errors.Join(err, <-consumeErr)
	}
	// The closer, sweeper and caught-up check stop with the consumer, before the Kafka client
	// closes.
	stop()
	<-closed
	<-swept
	<-checked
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

// publishFunc starts publishing alerts to the alerts topic, clears to the
// clears topic and device statuses to the device status topic, and returns
// a channel that receives the result once Kafka acknowledges them all or
// fails.
type publishFunc func(alerts []*pulsesyncv1.Alert, cleared []*pulsesyncv1.AlertCleared, statuses []*pulsesyncv1.DeviceStatus) <-chan error

// consumer polls batches of frames and, for each batch, writes the frames to
// the windows, records their devices' heartbeats, evaluates them against the
// thresholds, publishes any alerts and reconnects and then commits the
// batch's offsets.
// groupClient is what the consumer uses of its Kafka client, a *kgo.Client
// in the consumer group.
type groupClient interface {
	PollRecords(ctx context.Context, maxPollRecords int) kgo.Fetches
	AllowRebalance()
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	CommitUncommittedOffsets(ctx context.Context) error
}

type consumer struct {
	kafka      groupClient
	add        addFunc
	rules      *rules
	heartbeats *heartbeats
	publish    publishFunc
	markSent   func(context.Context, []claim) error
	// replica, if set, checks that the Redis replica holds the batch's
	// writes before it's committed (replicaBarrier.check).
	replica     func(context.Context) (replicaResult, error)
	batchSize   int
	maxSkew     time.Duration
	stepTimeout time.Duration
	now         func() time.Time
	m           *metrics
	log         *slog.Logger
}

// run consumes until ctx is cancelled. A batch is committed only once all of
// it is in the windows and its alerts are published. At shutdown the batch
// in hand is finished and committed; if a step can't succeed before then,
// it's left uncommitted and delivered again after a restart, which every step
// tolerates.
func (c *consumer) run(ctx context.Context) error {
	// Every poll, including the one interrupted by shutdown, blocks
	// rebalancing until it is released. Closing the client leaves the group,
	// which waits for that, so release it on every way out.
	defer c.kafka.AllowRebalance()
	// failed is whether a commit failed and hasn't been made since. Until it
	// is, its partition holds the heartbeat sweep's caught-up time back
	// (#100), however long the partition stays quiet: so polls give up after
	// a second, to try again.
	failed := false
	for {
		pollCtx, cancel := ctx, context.CancelFunc(func() {})
		if failed {
			pollCtx, cancel = context.WithTimeout(ctx, time.Second)
		}
		fetches := c.kafka.PollRecords(pollCtx, c.batchSize)
		cancel()
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		var fatal error
		fetches.EachError(func(topic string, partition int32, err error) {
			if failed && errors.Is(err, context.DeadlineExceeded) {
				return // the poll gave up, to retry the commit
			}
			fatal = cmp.Or(fatal, kafkagroup.Fatal(err))
			c.log.Warn("fetch failed", slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
		})
		if fatal != nil {
			return fatal
		}
		records := fetches.Records()
		if len(records) == 0 {
			if failed {
				// Every record polled is processed by now.
				failed = !c.commit(ctx, func(ctx context.Context) error { return c.kafka.CommitUncommittedOffsets(ctx) })
			}
			c.kafka.AllowRebalance()
			continue
		}

		start := time.Now()
		now := c.now()
		frames := c.decode(records, now)
		if len(frames) > 0 && !c.processReplicated(ctx, frames, now) {
			return nil // shutting down; the batch is redelivered later
		}
		if failed {
			// Including the earlier batch whose commit failed.
			failed = !c.commit(ctx, func(ctx context.Context) error { return c.kafka.CommitUncommittedOffsets(ctx) })
		} else {
			failed = !c.commit(ctx, func(ctx context.Context) error { return c.kafka.CommitRecords(ctx, records...) })
		}
		c.m.batchDuration.Observe(time.Since(start).Seconds())
		c.m.batchSize.Observe(float64(len(records)))
		c.kafka.AllowRebalance()
	}
}

// commit commits processed offsets with do, and reports whether it did. A
// batch whose commit fails is processed; it will be redelivered, which
// writes nothing new and publishes at most its alerts again.
func (c *consumer) commit(ctx context.Context, do func(context.Context) error) bool {
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	if err := do(commitCtx); err != nil {
		c.m.commitErrors.Inc()
		c.log.Warn("commit offsets failed", slog.Any("error", err))
		return false
	}
	return true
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

// processReplicated processes frames, then, if Redis has a replica, makes
// sure it holds what was written before the batch is committed. If that
// can't be told (the check failed, as when the primary stops mid-batch), or
// the primary changed since the previous check, some writes may be lost in
// the failover, so the batch is processed again, as a redelivery would be:
// on the new primary, once there is one. It returns false only if ctx is
// cancelled first.
//
// So one failover can make a batch be processed up to three times. If the
// primary stops after the batch's writes, the check fails, the second
// pass's check (on the new primary) reports the primary changed, and the
// third is confirmed or unreplicated. If it stops during the writes, they
// are retried until the new primary takes them, its check reports the
// change, and the second pass is the last. That's harmless, as a
// redelivered batch changes nothing; a check that reports the change can't
// tell whether the pass's writes all reached the new primary.
func (c *consumer) processReplicated(ctx context.Context, frames []*pulsesyncv1.TelemetryFrame, now time.Time) bool {
	backoff := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		if !c.process(ctx, frames, now) {
			return false
		}
		if c.replica == nil {
			return true
		}
		checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), replicaCheckTimeout)
		res, err := c.replica(checkCtx)
		cancel()
		switch res {
		case replicaConfirmed:
			return true
		case replicaTimedOut:
			c.m.unreplicated.Inc()
			c.log.Warn("the Redis replica didn't confirm the batch's writes in time; committing without waiting for it for a while",
				slog.Duration("timeout", replicaWaitTimeout), slog.Duration("for", replicaSkipFor), slog.Int("frames", len(frames)))
			return true
		case replicaSkipped:
			c.m.unreplicated.Inc()
			return true
		case replicaPrimaryChanged:
			// At shutdown, leave the batch for redelivery: another pass
			// wouldn't fit in the stop budget.
			if ctx.Err() != nil {
				return false
			}
			// Straight away: the new primary is up.
			c.log.Warn("the Redis primary changed during the batch; writing it again", slog.Int("attempt", attempt), slog.Int("frames", len(frames)))
			continue
		}
		c.m.redisFailed(err)
		c.log.Warn("replica check failed; writing the batch again", slog.Any("error", err), slog.Int("attempt", attempt), slog.Int("frames", len(frames)))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// process writes frames to the windows, records their devices' heartbeats,
// evaluates them, publishes their alerts and the reconnects found, and marks
// both done, in that order, each step retried until it succeeds. It returns
// false only if ctx is cancelled first; while Redis or Kafka is down, nothing
// is committed and the backlog grows.
func (c *consumer) process(ctx context.Context, frames []*pulsesyncv1.TelemetryFrame, now time.Time) bool {
	ok := c.retry(ctx, "window write", c.m.redisFailed, len(frames), c.stepTimeout, func(ctx context.Context) error {
		isNew, capTrimmed, err := c.add(ctx, frames, now)
		if err != nil {
			return err
		}
		c.m.capTrimmed.Add(float64(capTrimmed))
		for _, n := range isNew {
			if n {
				c.m.windowed.Inc()
			} else {
				c.m.duplicates.Inc()
			}
		}
		return nil
	})
	if !ok {
		return false
	}
	var back []reconnect
	if c.heartbeats != nil && !c.retry(ctx, "heartbeat write", c.m.redisFailed, len(frames), c.stepTimeout, func(ctx context.Context) error {
		var err error
		back, err = c.heartbeats.seen(ctx, frames, now)
		return err
	}) {
		return false
	}
	var out []outgoing
	var cleared []*pulsesyncv1.AlertCleared
	if c.rules != nil && !c.retry(ctx, "rule evaluation", c.m.redisFailed, len(frames), c.stepTimeout, func(ctx context.Context) error {
		var err error
		out, cleared, err = c.rules.evaluate(ctx, frames, now)
		return err
	}) {
		return false
	}
	if len(out) == 0 && len(back) == 0 {
		return true
	}
	var statuses []*pulsesyncv1.DeviceStatus
	var backCleared []*pulsesyncv1.AlertCleared
	if len(back) > 0 {
		statuses, backCleared = c.heartbeats.reconnected(back, c.now())
	}
	alerts := make([]*pulsesyncv1.Alert, len(out))
	claims := make([]claim, len(out))
	for i, o := range out {
		alerts[i], claims[i] = o.alert, o.claim
	}
	if len(cleared) > 0 {
		c.publishCleared(cleared)
	}
	// An attempt that times out leaves its produce running: an idempotent
	// produce already sent can't be cancelled. The next attempt waits for it
	// rather than starting another, so a Kafka outage holds one per batch.
	var done <-chan error
	if !c.retry(ctx, "alert publish", func(error) { c.m.produceErrors.Inc() }, len(frames), c.stepTimeout, func(ctx context.Context) error {
		if done == nil {
			done = c.publish(alerts, backCleared, statuses)
		}
		select {
		case err := <-done:
			done = nil
			return err
		case <-ctx.Done():
			return fmt.Errorf("alert: %w", ctx.Err())
		}
	}) {
		return false
	}
	// Until this succeeds a later breach may take a condition over after
	// takeOver and publish a second alert, which beats publishing none.
	if len(claims) > 0 && !c.retry(ctx, "alert mark sent", c.m.redisFailed, len(frames), markSentTimeout, func(ctx context.Context) error {
		return c.markSent(ctx, claims)
	}) {
		return false
	}
	// Until this succeeds the devices' next frames announce them again.
	if len(back) > 0 && !c.retry(ctx, "reconnect mark done", c.m.redisFailed, len(frames), markSentTimeout, func(ctx context.Context) error {
		return c.heartbeats.done(ctx, back)
	}) {
		return false
	}
	for _, a := range alerts {
		c.m.alerts.WithLabelValues(metricLabel(a.GetMetric()), severityLabel(a.GetSeverity())).Inc()
		c.m.detectDelay.Observe(a.GetHops().GetDetectedAt().AsTime().Sub(a.GetHops().GetConsumedAt().AsTime()).Seconds())
		c.log.Info("alert published", slog.Any("alert", a))
	}
	for _, st := range statuses {
		c.m.reconnects.Inc()
		c.log.Info("device reconnected", slog.Any("status", st))
	}
	countCleared(c.m, c.log, backCleared)
	return true
}

// publishCleared publishes the clears of conditions a breach reopened, in
// the background and once: they mustn't hold up the alerts, and a lost one
// leaves no client wrong, since the new alert replaces the condition. A
// Kafka outage holds at most one per batch, as the alerts' publish then
// blocks the next. One still pending after stepTimeout is reported then,
// once.
func (c *consumer) publishCleared(cleared []*pulsesyncv1.AlertCleared) {
	done := c.publish(nil, cleared, nil)
	go func() {
		var err error
		select {
		case err = <-done:
		case <-time.After(c.stepTimeout):
			c.m.closeErrors.Inc()
			c.log.Warn("the clears of reopened alert conditions aren't published yet; still waiting", slog.Int("clears", len(cleared)))
			err = <-done
		}
		if err != nil {
			c.m.closeErrors.Inc()
			c.log.Warn("publishing the clears of reopened alert conditions failed", slog.Any("error", err), slog.Int("clears", len(cleared)))
			return
		}
		countCleared(c.m, c.log, cleared)
	}()
}

// retry runs fn until it succeeds, with backoff, counting failures with count.
// Each attempt runs without ctx, bounded by timeout, so shutdown never
// abandons a step half way. It returns false only if ctx is cancelled first.
func (c *consumer) retry(ctx context.Context, step string, count func(error), frames int, timeout time.Duration, fn func(context.Context) error) bool {
	backoff := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		stepCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		err := fn(stepCtx)
		cancel()
		if err == nil {
			return true
		}
		count(err)
		c.log.Warn(step+" failed; retrying", slog.Any("error", err), slog.Int("attempt", attempt), slog.Int("frames", frames))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

func metricLabel(m pulsesyncv1.Metric) string {
	return strings.ToLower(strings.TrimPrefix(m.String(), "METRIC_"))
}

func severityLabel(s pulsesyncv1.Severity) string {
	return strings.ToLower(strings.TrimPrefix(s.String(), "SEVERITY_"))
}

// countCleared counts and logs published clears.
func countCleared(m *metrics, log *slog.Logger, cleared []*pulsesyncv1.AlertCleared) {
	for _, a := range cleared {
		m.cleared.WithLabelValues(metricLabel(a.GetMetric()), severityLabel(a.GetSeverity())).Inc()
		log.Info("alert condition cleared", slog.Any("cleared", a))
	}
}

// publishTo returns a publishFunc that produces alerts to AlertsTopic,
// clears to ClearsTopic and statuses to DeviceStatusTopic with produce (a
// client's ProduceSync). Alerts and clears are keyed by patient, so a
// patient's alerts, and their clears, stay in order, and statuses by device.
// Alerts are signed with key (persist stores only signed alerts), on a copy,
// so the caller's alerts are left as they were. The produce isn't bound to
// any attempt's context, so it ends only when Kafka answers or the client
// closes.
func publishTo(key alertsig.Key, produce func(context.Context, ...*kgo.Record) kgo.ProduceResults) publishFunc {
	return func(alerts []*pulsesyncv1.Alert, cleared []*pulsesyncv1.AlertCleared, statuses []*pulsesyncv1.DeviceStatus) <-chan error {
		done := make(chan error, 1)
		records := make([]*kgo.Record, 0, len(alerts)+len(cleared)+len(statuses))
		for _, a := range alerts {
			signed := proto.CloneOf(a)
			key.Sign(signed)
			b, err := proto.Marshal(signed)
			if err != nil {
				done <- fmt.Errorf("alert: %w", err)
				return done
			}
			records = append(records, &kgo.Record{Topic: AlertsTopic, Key: []byte(a.GetPatientId()), Value: b})
		}
		for _, a := range cleared {
			b, err := proto.Marshal(a)
			if err != nil {
				done <- fmt.Errorf("alert cleared: %w", err)
				return done
			}
			records = append(records, &kgo.Record{Topic: ClearsTopic, Key: []byte(a.GetPatientId()), Value: b})
		}
		for _, s := range statuses {
			b, err := proto.Marshal(s)
			if err != nil {
				done <- fmt.Errorf("device status: %w", err)
				return done
			}
			records = append(records, &kgo.Record{Topic: DeviceStatusTopic, Key: []byte(s.GetDeviceId()), Value: b})
		}
		go func() { done <- produce(context.Background(), records...).FirstErr() }()
		return done
	}
}

// redisLogger sends go-redis's log lines to the service's logger as message
// text, as the standard log package's are.
type redisLogger struct{ log *slog.Logger }

func (l redisLogger) Printf(ctx context.Context, format string, v ...any) {
	l.log.WarnContext(ctx, "redis: "+fmt.Sprintf(format, v...))
}
