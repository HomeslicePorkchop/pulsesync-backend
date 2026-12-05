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
	// The last hop and the whole alert, from the phone's receipts (#11).
	alertReceiveDelay *prometheus.HistogramVec
	alertEndToEnd     *prometheus.HistogramVec
	alertHopNegative  *prometheus.CounterVec
	cacheErrors       *prometheus.CounterVec

	liveConnections prometheus.Gauge
	liveEvents      *prometheus.CounterVec
	liveClosed      *prometheus.CounterVec
	liveInvalid     *prometheus.CounterVec
	liveDuplicates  prometheus.Counter
	liveDelay       prometheus.Histogram
	// Alerts that landed after their condition's last clear closed a newer
	// one, and alerts detected in the future: a worker's clock running fast
	// (#73, #107).
	liveLateAlerts   prometheus.Counter
	liveFutureAlerts prometheus.Counter
	// liveSignatures is 1 if alerts' signatures are checked (#39).
	liveSignatures prometheus.Gauge
}

// alertLatencyBuckets cover a push from well under a second to a phone in
// Doze or with the app's process starting, which can take minutes.
var alertLatencyBuckets = []float64{.05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120, 300}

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
			Help: "Threshold edits, by action: set or reset (a patient's override), ward_set or ward_reset (a ward's default); and outcome: conditional (made, the rule in force being the one the client loaded), stale (refused with 409: it had changed since) or unconditional (refused with 400: sent without the expected values; edits also invalid otherwise get that other 400 and aren't counted).",
		}, []string{"action", "outcome"}),
		registryChanges: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_registry_changes_total",
			Help: "FCM tokens registered and unregistered, and follows lists replaced, by action: register, unregister or follows.",
		}, []string{"action"}),
		alertReceipts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_alert_receipts_total",
			Help: "Alert receipts reported by the mobile app, by result: stored, repeat (already stored for that user and alert, or repeated in the batch) ignored (not an alert ID, or received_at outside 7 days before to 5 minutes after the server's clock), or capped (refused with 429: the user's hourly cap).",
		}, []string{"result"}),
		alertReceiveDelay: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "api_alert_receive_delay_seconds",
			Help:    "Time from the alert service dispatching an alert (dispatched_at) to a phone receiving it (received_at, the phone's clock), by delivery: foreground or background. Once per stored receipt.",
			Buckets: alertLatencyBuckets,
		}, []string{"delivery"}),
		alertEndToEnd: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "api_alert_end_to_end_seconds",
			Help:    "Time from the device sending the triggering frame (sent_at, the simulator's clock) to a phone receiving the alert (received_at, the phone's clock), by delivery. Once per stored receipt.",
			Buckets: alertLatencyBuckets,
		}, []string{"delivery"}),
		alertHopNegative: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "api_alert_hop_negative_total",
			Help: "Receipts whose received_at came before their alert's dispatched_at (hop receive) or sent_at (hop end_to_end): the clocks disagree. Left out of the latency histograms.",
		}, []string{"hop"}),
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
		liveSignatures: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "api_live_alert_signatures_checked",
			Help: "1 if the live feed sends only alerts the workers signed, 0 if there's no LOG_HASH_KEY to check them with.",
		}),
		liveDuplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "api_live_alerts_duplicate_total",
			Help: "Alerts not sent again because their alert_id was already sent.",
		}),
		liveLateAlerts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "api_live_alerts_late_total",
			Help: "Alerts detected before the alert their condition's last clear closed, which didn't reopen it; clients are sent a clear for each.",
		}),
		liveFutureAlerts: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "api_live_alerts_future_total",
			Help: "Alerts detected more than API_MAX_SKEW after the API read them: a worker's clock running fast.",
		}),
		liveDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "api_live_delay_seconds",
			Help:    "Time from ingest accepting a frame to the live feed queueing it to clients.",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5},
		}),
	}
	// Alerted on (infra/prometheus/rules), so the first after a restart shows
	// as an increase.
	m.liveInvalid.WithLabelValues(alertsTopic, "bad_signature")
	// Both hops from the start, so a dashboard shows 0 rather than no data.
	m.alertHopNegative.WithLabelValues("receive")
	m.alertHopNegative.WithLabelValues("end_to_end")
	// Every edit's outcomes too, so the first unconditional edit after a
	// restart shows as an increase.
	for _, action := range []string{"set", "reset", "ward_set", "ward_reset"} {
		for _, outcome := range []string{"conditional", "stale", "unconditional"} {
			m.thresholdEdits.WithLabelValues(action, outcome)
		}
	}
	m.reg.MustRegister(
		m.requests, m.requestDuration, m.authFailures, m.thresholdEdits, m.registryChanges, m.alertReceipts,
		m.alertReceiveDelay, m.alertEndToEnd, m.alertHopNegative, m.cacheErrors,
		m.liveConnections, m.liveEvents, m.liveClosed, m.liveInvalid, m.liveDuplicates, m.liveDelay, m.liveLateAlerts, m.liveFutureAlerts,
		m.liveSignatures,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}
