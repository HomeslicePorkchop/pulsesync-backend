package ingest

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// metrics are the ingest service's Prometheus metrics. They live in their own
// registry, so tests can create as many as they like.
type metrics struct {
	reg *prometheus.Registry

	requests        *prometheus.CounterVec
	rejected        *prometheus.CounterVec
	accepted        prometheus.Counter
	produceDuration *prometheus.HistogramVec
	registryDevices prometheus.Gauge
	registryErrors  prometheus.Counter
}

func newMetrics() *metrics {
	m := &metrics{
		reg: prometheus.NewRegistry(),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_http_requests_total",
			Help: "Telemetry requests by HTTP status code.",
		}, []string{"code"}),
		rejected: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ingest_frames_rejected_total",
			Help: "Telemetry frames rejected, by reason.",
		}, []string{"reason"}),
		accepted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_frames_accepted_total",
			Help: "Telemetry frames acknowledged by Kafka.",
		}),
		produceDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "ingest_produce_duration_seconds",
			Help:    "Time to produce a frame to Kafka until acknowledged, by result: ok, error (503) or abandoned (the client left first).",
			Buckets: []float64{.001, .002, .005, .01, .02, .05, .1, .2, .5, 1, 2, 5},
		}, []string{"result"}),
		registryDevices: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "ingest_registry_devices",
			Help: "Devices with an assigned patient in the cached device registry.",
		}),
		registryErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_registry_refresh_errors_total",
			Help: "Failed reloads of the device registry; the previous copy stays in use.",
		}),
	}
	m.reg.MustRegister(m.requests, m.rejected, m.accepted, m.produceDuration, m.registryDevices, m.registryErrors,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}
