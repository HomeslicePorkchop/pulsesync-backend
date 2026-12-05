package api

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"net/url"
	"strings"
	"testing"
	"time"
)

// alertPage is a GET /v1/patients/{id}/alerts reply.
type alertPage struct {
	From, To time.Time
	Alerts   []AlertRecord
	Next     *string
}

// insertAlert stores an alert for patient as persist would, detected at at,
// and returns its ID. The patient's alerts are deleted after the test.
func (s stack) insertAlert(t *testing.T, patient, metric string, at time.Time) string {
	t.Helper()
	id := fmt.Sprintf("%016x%016x", rand.Uint64(), rand.Uint64()) //nolint:gosec // not security-sensitive
	if _, err := s.db.Exec(t.Context(), `
		INSERT INTO alerts (alert_id, patient_id, metric, severity, value, threshold, window_seconds, sent_at, detected_at)
		VALUES ($1, $2, $3, 'CRITICAL', 131.5, 130, 30, $4, $5)`, id, patient, metric, at.Add(-time.Second), at); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.db.Exec(context.Background(), `DELETE FROM alerts WHERE patient_id = $1`, patient) })
	return id
}

func TestIntegrationAlertHistory(t *testing.T) {
	s := integrationStack(t)
	patient, _, _ := s.testPatient(t)
	other, _, _ := s.testPatient(t)
	srv := s.apiServer(t)

	end := time.Now().UTC().Truncate(time.Second)
	// Newest first: seven alerts a minute apart, two of them detected in
	// the same microsecond, so pages must break ties by ID.
	var want []string
	for i := range 6 {
		want = append(want, s.insertAlert(t, patient, "HEART_RATE", end.Add(-time.Duration(i+1)*time.Minute)))
	}
	tied := s.insertAlert(t, patient, "DEVICE_CONNECTION", end.Add(-3*time.Minute))
	if tied > want[2] {
		want = append(want[:2], append([]string{tied}, want[2:]...)...)
	} else {
		want = append(want[:3], append([]string{tied}, want[3:]...)...)
	}
	// At from, which is inclusive: the oldest.
	want = append(want, s.insertAlert(t, patient, "SPO2", end.Add(-time.Hour)))
	// Outside the range, and another patient's.
	s.insertAlert(t, patient, "SPO2", end.Add(-2*time.Hour))
	s.insertAlert(t, patient, "SPO2", end)
	s.insertAlert(t, other, "SPO2", end.Add(-time.Minute))

	path := "/v1/patients/" + patient + "/alerts?from=" + url.QueryEscape(end.Add(-time.Hour).Format(time.RFC3339)) +
		"&to=" + url.QueryEscape(end.Format(time.RFC3339))
	var all alertPage
	if code := call(t, srv, "uid-v", "GET", path, "", &all); code != 200 || all.Next != nil || len(all.Alerts) != len(want) {
		t.Fatalf("GET alerts = %d, %d alerts, next %v; want %d and no next", code, len(all.Alerts), all.Next, len(want))
	}
	for i, a := range all.Alerts {
		if a.AlertID != want[i] {
			t.Fatalf("alert %d = %s, want %s: not newest first", i, a.AlertID, want[i])
		}
	}
	first := all.Alerts[0]
	if first.Metric != "heart_rate" || first.Severity != "critical" || first.Value != 131.5 || first.Threshold != 130 ||
		first.WindowSeconds != 30 || !first.DetectedAt.Equal(end.Add(-time.Minute)) || !first.SentAt.Equal(end.Add(-time.Minute-time.Second)) {
		t.Errorf("first alert = %+v", first)
	}
	for _, a := range all.Alerts {
		if a.AlertID == tied && a.Metric != "device_connection" {
			t.Errorf("a device-connection alert's metric = %q, want device_connection", a.Metric)
		}
	}

	// Paging, 3 at a time, with an alert stored between pages: every alert
	// once, in order, and the new one in none of them.
	var got []string
	next := ""
	for pages := 0; ; pages++ {
		var page alertPage
		p := path + "&limit=3"
		if next != "" {
			p += "&before=" + url.QueryEscape(next)
		}
		if code := call(t, srv, "uid-v", "GET", p, "", &page); code != 200 || len(page.Alerts) > 3 || pages > 3 {
			t.Fatalf("page %d = %d with %d alerts", pages, code, len(page.Alerts))
		}
		for _, a := range page.Alerts {
			got = append(got, a.AlertID)
		}
		if pages == 0 {
			s.insertAlert(t, patient, "TEMPERATURE", end.Add(-30*time.Second))
		}
		if page.Next == nil {
			break
		}
		next = *page.Next
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("paged through %v, want %v", got, want)
	}

	// The default range is the hour up to now: not the alert at end-1h,
	// but those at end and end-30s.
	var recent alertPage
	if code := call(t, srv, "uid-v", "GET", "/v1/patients/"+patient+"/alerts", "", &recent); code != 200 || len(recent.Alerts) != len(want)+1 {
		t.Errorf("GET alerts with no range = %d with %d alerts, want the last hour's %d", code, len(recent.Alerts), len(want)+1)
	}

	// A cursor outside the request's range didn't come from it: one before
	// Postgres's earliest time, one that overflows pgx's encoding, and one
	// from another range.
	id := "0123456789abcdef0123456789abcdef"
	ranged := "/v1/patients/" + patient + "/alerts?from=" + url.QueryEscape(end.Add(-time.Hour).Format(time.RFC3339)) + "&to=" + url.QueryEscape(end.Format(time.RFC3339)) + "&before="
	for _, c := range []alertCursor{
		{detectedAt: time.UnixMicro(-300000000000000000), alertID: id},
		{detectedAt: time.UnixMicro(math.MinInt64), alertID: id},
		{detectedAt: end.Add(-2 * time.Hour), alertID: id},
		{detectedAt: end.Add(time.Hour), alertID: id},
	} {
		if code := call(t, srv, "uid-v", "GET", ranged+url.QueryEscape(c.String()), "", nil); code != 400 {
			t.Errorf("GET alerts before %v = %d, want 400", c.detectedAt, code)
		}
	}
	// The query sees from to the microsecond, so it returns an alert
	// detected in from's microsecond but before from itself; a next at
	// that alert is from the range.
	atFrom := alertCursor{detectedAt: end.Add(-time.Hour), alertID: id}
	inMicro := "/v1/patients/" + patient + "/alerts?from=" + url.QueryEscape(end.Add(-time.Hour+500*time.Nanosecond).Format(time.RFC3339Nano)) +
		"&to=" + url.QueryEscape(end.Format(time.RFC3339)) + "&before=" + url.QueryEscape(atFrom.String())
	if code := call(t, srv, "uid-v", "GET", inMicro, "", nil); code != 200 {
		t.Errorf("GET alerts before from's microsecond = %d, want 200", code)
	}

	for p, want := range map[string]int{
		"?limit=0":                 400,
		"?limit=501":               400,
		"?before=bm90IGEgY3Vyc29y": 400,
		"?before=%21%21":           400,
		"?from=2026-11-07T12:00:00Z&to=2026-11-07T11:00:00Z": 400,
		"?from=2026-10-01T00:00:00Z&to=2026-11-07T00:00:00Z": 400,
		"?from=yesterday": 400,
	} {
		if code := call(t, srv, "uid-v", "GET", "/v1/patients/"+patient+"/alerts"+p, "", nil); code != want {
			t.Errorf("GET alerts%s = %d, want %d", p, code, want)
		}
	}
	if code := call(t, srv, "uid-v", "GET", "/v1/patients/no-such-patient/alerts", "", nil); code != 404 {
		t.Errorf("GET alerts of an unknown patient = %d, want 404", code)
	}
	if code := call(t, srv, "", "GET", "/v1/patients/"+patient+"/alerts", "", nil); code != 401 {
		t.Errorf("GET alerts without a token = %d, want 401", code)
	}
	if code := call(t, srv, "uid-nobody", "GET", "/v1/patients/"+patient+"/alerts", "", nil); code != 403 {
		t.Errorf("GET alerts as a non-staff user = %d, want 403", code)
	}
}

// TestIntegrationAlertHistoryUsesItsIndex checks a month's page reads the
// (patient_id, detected_at, alert_id) index, bounded by the cursor.
func TestIntegrationAlertHistoryUsesItsIndex(t *testing.T) {
	s := integrationStack(t)
	patient, _, _ := s.testPatient(t)
	end := time.Now().UTC()
	s.insertAlert(t, patient, "HEART_RATE", end.Add(-time.Minute))
	plan := explain(t, s, alertsQuery, patient, end.Add(-31*24*time.Hour), end, "", 51)
	t.Logf("plan:\n%s", plan)
	if !strings.Contains(plan, "alerts_patient_detected_idx") || strings.Contains(plan, "Sort  (") {
		t.Errorf("the alert history query doesn't read its index in order")
	}
}
