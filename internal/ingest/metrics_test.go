package ingest

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// The rejections Prometheus alerts on are exported from the start, so the
// first one after a restart shows as an increase (#110).
func TestMetricsExportAlertedRejections(t *testing.T) {
	m := newMetrics()
	if got := testutil.CollectAndCount(m.rejected, "ingest_frames_rejected_total"); got != 2 {
		t.Fatalf("ingest_frames_rejected_total has %d series before any rejection, want 2 (not_from_gateway, registry_stale)", got)
	}
	for _, reason := range []string{reasonNotFromGateway, reasonRegistryStale} {
		if got := testutil.ToFloat64(m.rejected.WithLabelValues(reason)); got != 0 {
			t.Errorf("%s = %v, want 0", reason, got)
		}
	}
}
