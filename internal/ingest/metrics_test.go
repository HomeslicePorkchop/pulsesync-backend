package ingest

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// The rejections Prometheus alerts on are exported from the start, so the
// first one after a restart shows as an increase (#110).
func TestMetricsExportAlertedRejections(t *testing.T) {
	m := newMetrics()
	if got := testutil.CollectAndCount(m.rejected, "ingest_frames_rejected_total"); got != 1 {
		t.Fatalf("ingest_frames_rejected_total has %d series before any rejection, want 1 (not_from_gateway)", got)
	}
	if got := testutil.ToFloat64(m.rejected.WithLabelValues(reasonNotFromGateway)); got != 0 {
		t.Errorf("not_from_gateway = %v, want 0", got)
	}
}
