package persist

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// metrics are the persist service's Prometheus metrics, in their own registry:
// a set for each topic it stores.
type metrics struct {
	reg *prometheus.Registry

	telemetry *streamMetrics
	alerts    *streamMetrics
	// alertSignatures is 1 if alerts' signatures are checked (#39).
	alertSignatures prometheus.Gauge
}

// streamMetrics are one topic's consumer's metrics.
type streamMetrics struct {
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
		reg:       prometheus.NewRegistry(),
		telemetry: newStreamMetrics("persist_", Topic, "telemetry", "frames", "frame"),
		alerts:    newStreamMetrics("persist_alert_", AlertsTopic, "alerts", "alerts", "alert"),
		alertSignatures: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "persist_alert_signatures_checked",
			Help: "1 if only alerts the workers signed are stored, 0 if there's no LOG_HASH_KEY to check them with.",
		}),
	}
	m.reg.MustRegister(m.alertSignatures, collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m.telemetry.register(m.reg)
	m.alerts.register(m.reg)
	// Alerted on (infra/prometheus/rules), so the first after a restart shows
	// as an increase.
	m.alerts.invalid.WithLabelValues(reasonAlertSignature)
	return m
}

// newStreamMetrics names the metrics of the consumer of topic, which stores
// records (plural) in table, with prefix.
func newStreamMetrics(prefix, topic, table, records, record string) *streamMetrics {
	return &streamMetrics{
		inserted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: prefix + "rows_inserted_total",
			Help: "Rows written to the " + table + " table. An insert that commits but times out on the client is retried and then counted as duplicates.",
		}),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: prefix + "rows_duplicate_total",
			Help: "Records on the " + topic + " topic already stored (redelivered after a restart or rebalance), skipped.",
		}),
		invalid: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: prefix + "records_invalid_total",
			Help: "Records on the " + topic + " topic that aren't a storable " + record + ", skipped, by reason.",
		}, []string{"reason"}),
		insertErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: prefix + "insert_errors_total",
			Help: "Failed inserts of " + records + " that are retried until they succeed (lost connections, timeouts). Rows the database rejects outright are counted in " + prefix + "records_invalid_total.",
		}),
		batchDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    prefix + "batch_duration_seconds",
			Help:    "Time to insert a batch of " + records + " and commit its Kafka offsets, including retries.",
			Buckets: []float64{.001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5, 10, 30},
		}),
		batchSize: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    prefix + "batch_size",
			Help:    "Records per batch from the " + topic + " topic, including invalid ones.",
			Buckets: []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000},
		}),
		backlog: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: prefix + "backlog_records",
			Help: "Records on the " + topic + " topic not yet stored (the consumer group's lag).",
		}),
		backlogErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: prefix + "backlog_errors_total",
			Help: "Failed measurements of " + prefix + "backlog_records; the gauge keeps its last value.",
		}),
		groupErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: prefix + "kafka_group_errors_total",
			Help: "Times the " + topic + " consumer group session failed: the instance lost its partitions (e.g. it missed heartbeats for the 2 s session timeout) or couldn't join the group.",
		}),
	}
}

func (s *streamMetrics) register(reg *prometheus.Registry) {
	reg.MustRegister(s.inserted, s.duplicates, s.invalid, s.insertErrors, s.batchDuration, s.batchSize,
		s.backlog, s.backlogErrors, s.groupErrors)
}
