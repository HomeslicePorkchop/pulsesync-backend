package alerts

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// metrics are the alert service's Prometheus metrics, in their own registry.
type metrics struct {
	reg *prometheus.Registry

	consumed      prometheus.Counter
	invalid       prometheus.Counter
	duplicates    prometheus.Counter
	dispatched    *prometheus.CounterVec
	noRecipients  prometheus.Counter
	pushes        *prometheus.CounterVec
	fcmErrors     *prometheus.CounterVec
	tokensRemoved prometheus.Counter
	// tokensPurged counts tokens deleted for not being registered within
	// recipients.StaleAfter (#42).
	tokensPurged prometheus.Counter
	stepErrors   *prometheus.CounterVec
	// expired counts alerts dropped for being older than the max age (#119).
	expired prometheus.Counter
	// hopsUnrecorded counts alerts pushed without their alert_hops row.
	hopsUnrecorded prometheus.Counter
	dispatchDelay  prometheus.Histogram
	backlog        prometheus.Gauge
	backlogErrors  prometheus.Counter
	groupErrors    prometheus.Counter
	commitErrors   prometheus.Counter
	dryRun         prometheus.Gauge
	batchesCut     prometheus.Counter
	// badSignature counts alerts skipped for lacking the workers' signature,
	// and signatures is 1 if signatures are checked (#39).
	badSignature prometheus.Counter
	signatures   prometheus.Gauge
}

func newMetrics() *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		consumed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_consumed_total",
			Help: "Records consumed from the alerts topic.",
		}),
		invalid: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_invalid_total",
			Help: "Records skipped because they aren't a usable Alert (no alert_id, patient, severity or detected_at).",
		}),
		duplicates: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_duplicates_total",
			Help: "Alerts not pushed again because their alert_id was already dispatched.",
		}),
		expired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_expired_total",
			Help: "Alerts not pushed because they were detected longer ago than the workers' renotify interval plus a minute (6 min by default): a new group's first start, or a backlog after an outage.",
		}),
		dispatched: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "alerts_dispatched_total",
			Help: "Alerts dispatched to their recipients, by severity.",
		}, []string{"severity"}),
		noRecipients: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_no_recipients_total",
			Help: "Alerts dispatched to nobody: no one follows the patient or their ward with a current token.",
		}),
		pushes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "alerts_pushes_total",
			Help: "Pushes settled, by result: sent, dry_run (no service account key), token_invalid (removed), failed (refused for good), platform_auth (the project's APNs or web push credentials are missing), timed_out (still failing at the alert's push deadline) or service_error (FCM refusing the service's requests at the deadline).",
		}, []string{"result"}),
		fcmErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "alerts_fcm_errors_total",
			Help: "Failed FCM requests, retried or not, by FCM error code (or HTTP status).",
		}, []string{"code"}),
		tokensRemoved: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_tokens_removed_total",
			Help: "Registration tokens deleted because FCM said they are no longer valid.",
		}),
		tokensPurged: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_tokens_purged_total",
			Help: "Registration tokens deleted because they weren't registered again within 60 days (recipients.StaleAfter).",
		}),
		stepErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "alerts_step_errors_total",
			Help: "Failed attempts at a Redis or database step, which are retried, by step.",
		}, []string{"step"}),
		hopsUnrecorded: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_hops_unrecorded_total",
			Help: "Alerts whose hops couldn't be stored in alert_hops (tried once, then pushed anyway): their receipts give no latency.",
		}),
		dispatchDelay: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "alerts_dispatch_delay_seconds",
			Help:    "Time from the workers detecting an alert (detected_at) to the alert service dispatching it (dispatched_at).",
			Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
		}),
		backlog: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "alerts_consumer_lag",
			Help: "Alerts on the topic the consumer group hasn't committed yet. Every instance reports the whole group's; read it with max().",
		}),
		backlogErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_consumer_lag_errors_total",
			Help: "Failed measurements of the consumer group's lag.",
		}),
		groupErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_kafka_group_errors_total",
			Help: "Times the Kafka consumer group session failed: the instance lost its partitions (e.g. it missed heartbeats for the 2 s session timeout) or couldn't join the group.",
		}),
		commitErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_commit_errors_total",
			Help: "Failed offset commits; each is retried until it succeeds or its partition moves to another instance.",
		}),
		batchesCut: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_batches_cut_total",
			Help: "Batches cut short at the batch budget (15 s), their remaining alerts fetched again by the next poll.",
		}),
		badSignature: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "alerts_bad_signature_total",
			Help: "Records skipped because they don't carry the workers' signature (#39), so aren't pushed.",
		}),
		signatures: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "alerts_signatures_checked",
			Help: "1 if only alerts the workers signed are pushed, 0 if there's no LOG_HASH_KEY to check them with.",
		}),
		dryRun: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "alerts_dry_run",
			Help: "1 if the service has no Firebase service account key and only logs pushes, else 0.",
		}),
	}
	// Alerted on (infra/prometheus/rules), so the first after a restart shows
	// as an increase.
	m.pushes.WithLabelValues("service_error")
	m.reg.MustRegister(
		m.consumed, m.invalid, m.duplicates, m.expired, m.dispatched, m.noRecipients, m.pushes, m.fcmErrors,
		m.tokensRemoved, m.tokensPurged, m.stepErrors, m.hopsUnrecorded, m.dispatchDelay, m.backlog, m.backlogErrors, m.groupErrors, m.commitErrors, m.dryRun, m.batchesCut,
		m.badSignature, m.signatures,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}
