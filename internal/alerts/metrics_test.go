package alerts

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// The push results Prometheus alerts on are exported from the start, so the
// first one after a restart shows as an increase (#110).
func TestMetricsExportAlertedPushResults(t *testing.T) {
	m := newMetrics()
	if got := testutil.CollectAndCount(m.pushes, "alerts_pushes_total"); got != 1 {
		t.Fatalf("alerts_pushes_total has %d series before any push, want 1 (service_error)", got)
	}
	if got := testutil.ToFloat64(m.pushes.WithLabelValues("service_error")); got != 0 {
		t.Errorf("service_error = %v, want 0", got)
	}
}
