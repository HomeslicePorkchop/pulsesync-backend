package api

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
)

const goodID = "0123456789abcdef0123456789abcdef"

func receiptJSON(id, at, delivery string) string {
	return fmt.Sprintf(`{"alert_id": %q, "received_at": %q, "delivery": %q}`, id, at, delivery)
}

// receiptsNow is the server's clock in the parse tests: the receipts below
// are from just before it.
var receiptsNow = time.Date(2026, 11, 16, 10, 0, 0, 0, time.UTC)

func TestParseReceipts(t *testing.T) {
	body := `{"receipts": [` + receiptJSON(goodID, "2026-11-16T09:30:00.250Z", "foreground") + `, ` +
		receiptJSON("not-an-alert", "2026-11-16T09:30:01Z", "background") + `, ` +
		receiptJSON(goodID[:31]+"0", "2026-11-16T10:30:00.5+01:00", "background") + `]}`
	got, ignored, err := parseReceipts(strings.NewReader(body), receiptsNow)
	if err != nil {
		t.Fatal(err)
	}
	if ignored != 1 || len(got) != 2 {
		t.Fatalf("got %d receipts, %d ignored; want 2 and the non-alert ID ignored", len(got), ignored)
	}
	if got[0].AlertID != goodID || got[0].Delivery != "foreground" ||
		!got[0].ReceivedAt.Equal(time.Date(2026, 11, 16, 9, 30, 0, 250e6, time.UTC)) {
		t.Errorf("first receipt = %+v", got[0])
	}
	if got[1].ReceivedAt.Location() != time.UTC || !got[1].ReceivedAt.Equal(time.Date(2026, 11, 16, 9, 30, 0, 500e6, time.UTC)) {
		t.Errorf("an offset time = %v, want it in UTC", got[1].ReceivedAt)
	}
	if got, _, err := parseReceipts(strings.NewReader(`{"receipts": []}`), receiptsNow); err != nil || len(got) != 0 {
		t.Errorf("an empty batch: %v, %v", got, err)
	}
}

func TestParseReceiptsRejectsMalformedBodies(t *testing.T) {
	many := make([]string, maxReceipts+1)
	for i := range many {
		many[i] = receiptJSON(goodID, "2026-11-16T09:30:00Z", "foreground")
	}
	for name, body := range map[string]string{
		"over the limit":    `{"receipts": [` + strings.Join(many, ",") + `]}`,
		"bad timestamp":     `{"receipts": [` + receiptJSON(goodID, "16/11/2026 09:30", "foreground") + `]}`,
		"bad delivery":      `{"receipts": [` + receiptJSON(goodID, "2026-11-16T09:30:00Z", "push") + `]}`,
		"missing field":     `{"receipts": [{"alert_id": "` + goodID + `", "received_at": "2026-11-16T09:30:00Z"}]}`,
		"unknown field":     `{"receipts": [], "user_id": "someone-else"}`,
		"unknown in item":   `{"receipts": [{"alert_id": "` + goodID + `", "received_at": "2026-11-16T09:30:00Z", "delivery": "foreground", "x": 1}]}`,
		"no receipts key":   `{}`,
		"null receipts":     `{"receipts": null}`,
		"not JSON":          `receipts`,
		"wrong type":        `{"receipts": [{"alert_id": 7, "received_at": "2026-11-16T09:30:00Z", "delivery": "foreground"}]}`,
		"trailing document": `{"receipts": []} {}`,
	} {
		if _, _, err := parseReceipts(strings.NewReader(body), receiptsNow); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// TestParseReceiptsIgnoresImplausibleTimes checks receipts from a phone
// clock far off are left out, not rejected: the app drops a 400 batch.
func TestParseReceiptsIgnoresImplausibleTimes(t *testing.T) {
	at := func(d time.Duration) string { return receiptsNow.Add(d).Format(time.RFC3339Nano) }
	body := `{"receipts": [` + receiptJSON(goodID, at(-7*24*time.Hour+time.Minute), "foreground") + `, ` +
		receiptJSON(goodID, at(4*time.Minute), "foreground") + `, ` +
		receiptJSON(goodID, at(-8*24*time.Hour), "foreground") + `, ` +
		receiptJSON(goodID, at(time.Hour), "foreground") + `, ` +
		receiptJSON(goodID, "0001-01-01T00:00:00Z", "foreground") + `, ` +
		receiptJSON(goodID, at(-receiptsBefore), "foreground") + `, ` + // the edges are in
		receiptJSON(goodID, at(receiptsAfter), "foreground") + `, ` +
		receiptJSON(goodID, at(receiptsAfter+time.Millisecond), "foreground") + `]}`
	got, ignored, err := parseReceipts(strings.NewReader(body), receiptsNow)
	if err != nil || len(got) != 4 || ignored != 4 {
		t.Errorf("got %d receipts, %d ignored, %v; want the four from 7 days before to 5 minutes after now", len(got), ignored, err)
	}
}

func TestCountReceipts(t *testing.T) {
	m := newMetrics()
	sent := receiptsNow.Add(-2 * time.Second)
	dispatched := receiptsNow.Add(-time.Second)
	ahead := receiptsNow.Add(time.Second) // the phone's clock is behind
	stored := []storedReceipt{
		{Receipt: Receipt{ReceivedAt: receiptsNow, Delivery: "foreground"}, SentAt: &sent, DispatchedAt: &dispatched},
		{Receipt: Receipt{ReceivedAt: receiptsNow, Delivery: "background"}, SentAt: &sent, DispatchedAt: &ahead},
		{Receipt: Receipt{ReceivedAt: receiptsNow, Delivery: "foreground"}}, // no hops recorded
	}
	countReceipts(m, 5, stored, 2) // 5 parsed, 3 new, 2 not alerts
	for result, want := range map[string]float64{"stored": 3, "repeat": 2, "ignored": 2} {
		if got := testutil.ToFloat64(m.alertReceipts.WithLabelValues(result)); got != want {
			t.Errorf("%s = %v, want %v", result, got, want)
		}
	}
	// The first receipt's two latencies, and the second's end to end; its
	// negative last hop is counted apart.
	for name, h := range map[string]*prometheus.HistogramVec{"receive": m.alertReceiveDelay, "end_to_end": m.alertEndToEnd} {
		if n := testutil.CollectAndCount(h); n != map[string]int{"receive": 1, "end_to_end": 2}[name] {
			t.Errorf("%s has %d series, want one per delivery observed", name, n)
		}
	}
	if got := histogramSum(t, m.alertReceiveDelay, "foreground"); got != 1 {
		t.Errorf("receive delay sum = %v s, want 1", got)
	}
	if got := histogramSum(t, m.alertEndToEnd, "foreground") + histogramSum(t, m.alertEndToEnd, "background"); got != 4 {
		t.Errorf("end to end sum = %v s, want 2 + 2", got)
	}
	if got := testutil.ToFloat64(m.alertHopNegative.WithLabelValues("receive")); got != 1 {
		t.Errorf("negative receive hops = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.alertHopNegative.WithLabelValues("end_to_end")); got != 0 {
		t.Errorf("negative end-to-end hops = %v, want 0", got)
	}
}

// histogramSum is the sum of h's observations for delivery.
func histogramSum(t *testing.T, h *prometheus.HistogramVec, delivery string) float64 {
	t.Helper()
	var pb dto.Metric
	if err := h.WithLabelValues(delivery).(prometheus.Metric).Write(&pb); err != nil {
		t.Fatal(err)
	}
	return pb.GetHistogram().GetSampleSum()
}
