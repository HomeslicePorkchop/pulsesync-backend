package workers

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/redis/go-redis/v9"
)

// metrics are the stream workers' Prometheus metrics, in their own registry.
type metrics struct {
	reg *prometheus.Registry

	windowed      prometheus.Counter
	duplicates    prometheus.Counter
	invalid       *prometheus.CounterVec
	redisErrors   prometheus.Counter
	redisRejected *prometheus.CounterVec
	capTrimmed    prometheus.Counter
	consumeDelay  prometheus.Histogram
	batchDuration prometheus.Histogram
	batchSize     prometheus.Histogram
	backlog       prometheus.Gauge
	backlogErrors prometheus.Counter
	groupErrors   prometheus.Counter

	alerts             *prometheus.CounterVec
	cleared            *prometheus.CounterVec
	closeErrors        prometheus.Counter
	suppressed         prometheus.Counter
	late               prometheus.Counter
	produceErrors      prometheus.Counter
	detectDelay        prometheus.Histogram
	rules              prometheus.Gauge
	thresholdErrors    prometheus.Counter
	thresholdsNotified prometheus.Counter

	disconnects       prometheus.Counter
	reconnects        prometheus.Counter
	disconnectDelay   prometheus.Histogram
	heartbeatErrors   prometheus.Counter
	caughtUpLag       prometheus.Gauge
	caughtUpErrors    prometheus.Counter
	caughtUpFallbacks prometheus.Counter
	commitErrors      prometheus.Counter
	unreplicated      prometheus.Counter
}

func newMetrics() *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		windowed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_frames_windowed_total",
			Help: "Frames added to their patient's windows in Redis.",
		}),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_frames_duplicate_total",
			Help: "Frames already in their windows (redelivered after a restart or rebalance), skipped.",
		}),
		invalid: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "workers_records_invalid_total",
			Help: "Records on the telemetry topic that aren't a usable frame, skipped, by reason.",
		}, []string{"reason"}),
		redisErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_redis_errors_total",
			Help: "Failed Redis steps of a batch (window and heartbeat writes, rule evaluation, marking alerts sent and reconnects done), retried until they succeed. While they fail, nothing is committed and workers_backlog_records grows.",
		}),
		redisRejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "workers_redis_rejected_total",
			Help: "Redis replies that retrying is unlikely to get past, by reply: oom (used memory over maxmemory) or wrongtype (a key holding the wrong kind of value). Counted in workers_redis_errors_total, workers_alert_close_errors_total or workers_heartbeat_errors_total too. Batches are retried until they succeed, so these stall every partition until someone fixes Redis.",
		}, []string{"reply"}),
		capTrimmed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_window_cap_trimmed_total",
			Help: "Readings dropped because a window reached its cap (20 per second of window length) before they aged out: that patient's window covers less than WORKERS_WINDOW.",
		}),
		consumeDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "workers_consume_delay_seconds",
			Help:    "Time from ingest accepting a frame (ingested_at) to a worker polling it from Kafka.",
			Buckets: []float64{.001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10, 30},
		}),
		batchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "workers_batch_duration_seconds",
			Help:    "Time to write a batch to its windows and commit its Kafka offsets, including retries.",
			Buckets: []float64{.0005, .001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10},
		}),
		batchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "workers_batch_size",
			Help:    "Records per batch, including invalid ones.",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000},
		}),
		backlog: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "workers_backlog_records",
			Help: "Frames on the telemetry topic not yet processed (the consumer group's lag).",
		}),
		backlogErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_backlog_errors_total",
			Help: "Failed backlog measurements; the gauge keeps its last value.",
		}),
		groupErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_kafka_group_errors_total",
			Help: "Times the Kafka consumer group session failed: the instance lost its partitions (e.g. it missed heartbeats for the 2 s session timeout) or couldn't join the group.",
		}),
		alerts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "workers_alerts_total",
			Help: "Alerts published to the alerts topic, by metric and severity. A redelivered triggering frame publishes its alert again (same alert_id).",
		}, []string{"metric", "severity"}),
		cleared: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "workers_alert_clears_total",
			Help: "AlertCleared messages published to the alert-clears topic, by metric and severity: alert conditions closed. A close retried after a failure may publish its clear again (same alert_id).",
		}, []string{"metric", "severity"}),
		closeErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_alert_close_errors_total",
			Help: "Failed attempts to close alert conditions (Redis or Kafka), and clears Kafka hasn't acknowledged within 5 s (counted once each); a condition not closed is taken again after 15 s.",
		}),
		suppressed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_alerts_suppressed_total",
			Help: "Threshold breaches not alerted because an alert for the same ongoing condition was already sent.",
		}),
		late: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_frames_late_total",
			Help: "Frames that arrived longer than WORKERS_ALERT_MAX_AGE ago (a backlog): windowed, but not evaluated for alerts.",
		}),
		produceErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_alert_produce_errors_total",
			Help: "Failed attempts to publish a batch's alerts, retried until they succeed.",
		}),
		detectDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "workers_detect_delay_seconds",
			Help:    "Time from a worker polling the triggering frame (consumed_at) to the alert being detected (detected_at): evaluating its batch, claiming the condition and publishing.",
			Buckets: []float64{.001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10, 30},
		}),
		rules: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "workers_rules",
			Help: "Threshold rules held: the global defaults, plus the full merged rules of each patient whose rules differ (an override, or a ward with rules of its own), so it grows with the patients on such wards.",
		}),
		thresholdErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_thresholds_refresh_errors_total",
			Help: "Failed reloads of the thresholds table, or of listening for changes to it; the previous rules stay in use.",
		}),
		thresholdsNotified: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_thresholds_notified_total",
			Help: "Threshold changes announced by the API, each followed by a reload.",
		}),
		disconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_device_disconnects_total",
			Help: "Devices flagged as disconnected: DISCONNECTED statuses published to the device-status topic. A sweep retried after a failure may publish one again.",
		}),
		reconnects: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_device_reconnects_total",
			Help: "Disconnected devices that sent again: ONLINE statuses published to the device-status topic. A redelivered frame may publish one again.",
		}),
		disconnectDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "workers_disconnect_detect_delay_seconds",
			Help:    "Time from a disconnected device's last frame arriving (last_seen_at) to a worker flagging it (detected_at): WORKERS_HEARTBEAT_TIMEOUT plus up to a sweep interval, plus the 1 s the caught-up time trails now, plus any consumer lag.",
			Buckets: []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 15, 20, 30, 60},
		}),
		heartbeatErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_heartbeat_errors_total",
			Help: "Failed heartbeat sweeps (Redis or Kafka), and disconnects Kafka hasn't acknowledged within 5 s (counted once each); a device not flagged is taken again after 2 s.",
		}),
		caughtUpLag: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "workers_heartbeat_caught_up_lag_seconds",
			Help: "How long ago the time is that the workers have recorded every telemetry frame before, which the heartbeat sweep goes by: normally about 1 s; from the worker's start until a check first finds them caught up. While it grows (the workers are behind), no device is flagged or renotified, for up to WORKERS_HEARTBEAT_MAX_LAG.",
		}),
		caughtUpFallbacks: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_heartbeat_lag_fallbacks_total",
			Help: "Heartbeat sweeps that went by WORKERS_HEARTBEAT_MAX_LAG before now, the workers being further behind: devices whose frames were still waiting may have been flagged.",
		}),
		commitErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_commit_errors_total",
			Help: "Batches whose offsets couldn't be committed; they're delivered again later, and until then the heartbeat sweep's caught-up time can't pass them.",
		}),
		unreplicated: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_redis_unreplicated_batches_total",
			Help: "Batches committed without the Redis replica confirming it holds their writes: it didn't within 500 ms (it's down or far behind), after which batches don't wait for it for 10 s. If the primary stops before the replica has them, these batches' window samples are lost. Only counted when Redis is reached through Sentinel.",
		}),
		caughtUpErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "workers_heartbeat_caught_up_errors_total",
			Help: "Failed checks of how far the workers have caught up (Kafka admin requests); the sweep goes by the last time found.",
		}),
	}
	// Alerted on (infra/prometheus/rules), so the first after a restart shows
	// as an increase.
	m.redisRejected.WithLabelValues(replyOOM)
	m.redisRejected.WithLabelValues(replyWrongType)
	m.reg.MustRegister(m.windowed, m.duplicates, m.invalid, m.redisErrors, m.redisRejected, m.capTrimmed, m.consumeDelay, m.batchDuration,
		m.batchSize, m.backlog, m.backlogErrors, m.groupErrors,
		m.alerts, m.cleared, m.closeErrors, m.suppressed, m.late, m.produceErrors, m.detectDelay, m.rules, m.thresholdErrors, m.thresholdsNotified,
		m.disconnects, m.reconnects, m.disconnectDelay, m.heartbeatErrors, m.caughtUpLag, m.caughtUpErrors, m.caughtUpFallbacks, m.commitErrors, m.unreplicated,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Labels of workers_redis_rejected_total.
const (
	replyOOM       = "oom"
	replyWrongType = "wrongtype"
)

// redisFailed counts a failed Redis step of a batch.
func (m *metrics) redisFailed(err error) {
	m.redisErrors.Inc()
	m.countRejected(err)
}

// countRejected counts err in workers_redis_rejected_total if it's a Redis
// reply that a retry is unlikely to get past (#84): out of memory, or a key
// of the wrong type. Errors raised inside a script keep the reply's prefix.
func (m *metrics) countRejected(err error) {
	switch {
	case redis.HasErrorPrefix(err, "OOM "):
		m.redisRejected.WithLabelValues(replyOOM).Inc()
	case redis.HasErrorPrefix(err, "WRONGTYPE"):
		m.redisRejected.WithLabelValues(replyWrongType).Inc()
	}
}
