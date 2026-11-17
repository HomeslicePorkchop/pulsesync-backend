package api

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// metrics are the API's Prometheus metrics, in their own registry.
type metrics struct {
	reg *prometheus.Registry

	requests        *prometheus.CounterVec
	requestDuration *prometheus.HistogramVec
	authFailures    *prometheus.CounterVec
	thresholdEdits  *prometheus.CounterVec
	registryChanges *prometheus.CounterVec
	alertReceipts   *prometheus.CounterVec
	cacheErrors     *prometheus.CounterVec

	liveConnections prometheus.Gauge
	liveEvents      *prometheus.CounterVec
	liveClosed      *prometheus.CounterVec
	liveInvalid     *prometheus.CounterVec
	liveDuplicates  prometheus.Counter
	liveDelay       prometheus.Histogram
}

func newMetrics() *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_requests_total",
			Help: "REST requests (and live feed upgrades), by route pattern and status code.",
		}, []string{"route", "code"}),
		requestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "api_request_duration_seconds",
			Help:    "Time to serve a REST request, by route pattern. Live feed connections count until they close.",
			Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		}, []string{"route"}),
		authFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_auth_failures_total",
			Help: "Requests and live feed connections refused, by reason: missing_token, invalid_token, not_staff or keys_unavailable.",
		}, []string{"reason"}),
		thresholdEdits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_threshold_edits_total",
			Help: "Threshold edits, by action: set or reset (a patient's override), ward_set or ward_reset (a ward's default).",
		}, []string{"action"}),
		registryChanges: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_registry_changes_total",
			Help: "FCM tokens registered and unregistered, and follows lists replaced, by action: register, unregister or follows.",
		}, []string{"action"}),
		alertReceipts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_alert_receipts_total",
			Help: "Alert receipts reported by the mobile app, by result: stored, repeat (already stored for that user and alert, or repeated in the batch) ignored (not an alert ID, or received_at outside 7 days before to 5 minutes after the server's clock), or capped (refused with 429: the user's hourly cap).",
		}, []string{"result"}),
		cacheErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_cache_refresh_errors_total",
			Help: "Failed reloads of the staff list or the device and ward directory; the previous copy is kept.",
		}, []string{"cache"}),
		liveConnections: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "api_live_connections",
			Help: "Open live feed WebSocket connections.",
		}),
		liveEvents: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_live_events_sent_total",
			Help: "Events queued to live feed clients, by type.",
		}, []string{"type"}),
		liveClosed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_live_closed_total",
			Help: "Live feed connections closed by the server, by reason.",
		}, []string{"reason"}),
		liveInvalid: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_live_records_invalid_total",
			Help: "Kafka records the live feed skipped, by topic and reason.",
		}, []string{"topic", "reason"}),
		liveDuplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "api_live_alerts_duplicate_total",
			Help: "Alerts not sent again because their alert_id was already sent.",
		}),
		liveDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "api_live_delay_seconds",
			Help:    "Time from ingest accepting a frame to the live feed queueing it to clients.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		}),
	}
	m.reg.MustRegister(
		m.requests, m.requestDuration, m.authFailures, m.thresholdEdits, m.registryChanges, m.alertReceipts, m.cacheErrors,
		m.liveConnections, m.liveEvents, m.liveClosed, m.liveInvalid, m.liveDuplicates, m.liveDelay,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}
