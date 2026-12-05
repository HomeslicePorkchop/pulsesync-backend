package persist

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// metrics are the persist service's Prometheus metrics, in their own registry.
type metrics struct {
	reg *prometheus.Registry

	inserted      prometheus.Counter
	duplicates    prometheus.Counter
	invalid       *prometheus.CounterVec
	insertErrors  prometheus.Counter
	batchDuration prometheus.Histogram
	batchSize     prometheus.Histogram
	backlog       prometheus.Gauge
	backlogErrors prometheus.Counter
	groupErrors   prometheus.Counter
}

func newMetrics() *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		inserted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "persist_rows_inserted_total",
			Help: "Telemetry rows written to TimescaleDB. An insert that commits but times out on the client is retried and then counted as duplicates.",
		}),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "persist_rows_duplicate_total",
			Help: "Frames already stored (redelivered after a restart or rebalance), skipped.",
		}),
		invalid: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "persist_records_invalid_total",
			Help: "Records on the telemetry topic that aren't a storable frame, skipped, by reason.",
		}, []string{"reason"}),
		insertErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "persist_insert_errors_total",
			Help: "Failed inserts that are retried until they succeed (lost connections, timeouts). Rows the database rejects outright are counted in persist_records_invalid_total.",
		}),
		batchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "persist_batch_duration_seconds",
			Help:    "Time to insert a batch and commit its Kafka offsets, including retries.",
			Buckets: []float64{.001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10, 30},
		}),
		batchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "persist_batch_size",
			Help:    "Records per batch, including invalid ones.",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000},
		}),
		backlog: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "persist_backlog_records",
			Help: "Frames on the telemetry topic not yet stored (the consumer group's lag).",
		}),
		backlogErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "persist_backlog_errors_total",
			Help: "Failed backlog measurements; the gauge keeps its last value.",
		}),
		groupErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "persist_kafka_group_errors_total",
			Help: "Times the Kafka consumer group session failed: the instance lost its partitions (e.g. it missed heartbeats for the 2 s session timeout) or couldn't join the group.",
		}),
	}
	m.reg.MustRegister(m.inserted, m.duplicates, m.invalid, m.insertErrors, m.batchDuration, m.batchSize,
		m.backlog, m.backlogErrors, m.groupErrors,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}
