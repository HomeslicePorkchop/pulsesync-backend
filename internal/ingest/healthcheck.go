package ingest

import "github.com/HomeslicePorkchop/pulsesync-backend/internal/health"

// Healthcheck probes the running service's /healthz on INGEST_METRICS_ADDR,
// for the container healthcheck.
func Healthcheck() error {
	return health.Check(env("INGEST_METRICS_ADDR", ":9101"))
}
