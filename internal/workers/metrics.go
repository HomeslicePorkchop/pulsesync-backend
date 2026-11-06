package workers

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// metrics are the stream workers' Prometheus metrics, in their own registry.
type metrics struct {
	reg *prometheus.Registry

	windowed      prometheus.Counter
	duplicates    prometheus.Counter
	invalid       *prometheus.CounterVec
	redisErrors   prometheus.Counter
	capTrimmed    prometheus.Counter
	consumeDelay  prometheus.Histogram
	batchDuration prometheus.Histogram
	batchSize     prometheus.Histogram
	backlog       prometheus.Gauge
	backlogErrors prometheus.Counter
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
			Help: "Failed window writes, retried until they succeed.",
		}),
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
	}
	m.reg.MustRegister(m.windowed, m.duplicates, m.invalid, m.redisErrors, m.capTrimmed, m.consumeDelay, m.batchDuration,
		m.batchSize, m.backlog, m.backlogErrors,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}
