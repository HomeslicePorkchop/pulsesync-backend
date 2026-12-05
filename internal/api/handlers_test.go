package api

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestParseEdit(t *testing.T) {
	for body, wantErr := range map[string]string{
		`{"min_value": 90, "max_value": null, "expected_min": 90, "expected_max": null}`:      "",
		`{"min_value": null, "max_value": 99, "expected_updated_at": "2026-11-20T09:30:00Z"}`: "",
		`{"min_value": 90}`:                                 "max_value is required",
		`{"max_value": 99}`:                                 "min_value is required",
		`{}`:                                                "min_value is required",
		`{"min_value": null, "max_value": null}`:            "at least one",
		`{"min_value": 95, "max_value": 90}`:                "below max_value",
		`{"min_value": 90, "max_value": 90}`:                "below max_value",
		`{"min_value": -1, "max_value": null}`:              "from 0 to 100",
		`{"min_value": 90, "max_value": 101}`:               "from 0 to 100",
		`{"min_value": "90", "max_value": null}`:            "numbers or null",
		`{"min_value": 90, "max_value": null, "window": 5}`: "isn't a field",
		`[90, 99]`: "JSON object",
		`not json`: "JSON object",
		`{"min_value": 90, "max_value": null} trailing`: "JSON object",
	} {
		_, err := parseEdit(strings.NewReader(body), "SPO2")
		switch {
		case wantErr == "" && err != nil:
			t.Errorf("%s: %v", body, err)
		case wantErr != "" && (err == nil || !strings.Contains(err.Error(), wantErr)):
			t.Errorf("%s: error %v, want one containing %q", body, err, wantErr)
		}
	}
	if _, err := parseEdit(strings.NewReader(`{"min_value": 40, "max_value": 150, "expected_min": 40, "expected_max": 140}`), "HEART_RATE"); err != nil {
		t.Errorf("heart rate 40 to 150 bpm rejected: %v", err)
	}
	if _, err := parseEdit(strings.NewReader(`{"min_value": 30, "max_value": 50}`), "TEMPERATURE"); err == nil ||
		!strings.Contains(err.Error(), "from 25 to 45") {
		t.Errorf("temperature 50 °C accepted: %v", err)
	}
	big := `{"min_value": 90, "max_value": null, "x": "` + strings.Repeat("a", maxEditBody) + `"}`
	if _, err := parseEdit(strings.NewReader(big), "SPO2"); err == nil || !strings.Contains(err.Error(), "bytes") {
		t.Errorf("an oversized body was accepted: %v", err)
	}
}

func TestHistoryParams(t *testing.T) {
	now := time.Date(2026, 11, 7, 12, 0, 0, 0, time.UTC)
	for query, want := range map[string]struct {
		from, to time.Time
		bucket   time.Duration
		upToNow  bool
		err      string
	}{
		"": {from: now.Add(-time.Hour), to: now, bucket: 5 * time.Second, upToNow: true},
		// Up to now, the buckets can run maxSkew (5 min here) past now: 30 min
		// of 1s buckets is too many, though 25 min with to given isn't.
		"from=2026-11-07T11:35:00Z":                                     {from: now.Add(-25 * time.Minute), to: now, bucket: 5 * time.Second, upToNow: true},
		"from=2026-11-07T11:35:00Z&to=2026-11-07T12:00:00Z":             {from: now.Add(-25 * time.Minute), to: now, bucket: time.Second},
		"from=2026-11-07T11:45:00Z":                                     {from: now.Add(-15 * time.Minute), to: now, bucket: time.Second, upToNow: true},
		"bucket=1s&from=2026-11-07T11:35:00Z":                           {err: "too narrow"},
		"from=2026-11-07T11:45:00Z&to=2026-11-07T12:00:00Z":             {from: now.Add(-15 * time.Minute), to: now, bucket: time.Second},
		"from=2026-11-06T12:00:00Z&to=2026-11-07T12:00:00Z":             {from: now.Add(-24 * time.Hour), to: now, bucket: time.Minute},
		"from=2026-10-31T12:00:00Z&to=2026-11-07T12:00:00Z":             {from: now.Add(-7 * 24 * time.Hour), to: now, bucket: 15 * time.Minute},
		"from=2026-10-08T12:00:00Z&to=2026-11-07T12:00:00Z":             {from: now.Add(-30 * 24 * time.Hour), to: now, bucket: time.Hour},
		"to=2026-11-07T10:00:00Z":                                       {from: now.Add(-3 * time.Hour), to: now.Add(-2 * time.Hour), bucket: 5 * time.Second},
		"bucket=10s":                                                    {from: now.Add(-time.Hour), to: now, bucket: 10 * time.Second, upToNow: true},
		"from=2026-11-07T12:00:00%2B01:00&to=2026-11-07T12:00:00Z":      {from: now.Add(-time.Hour), to: now, bucket: 5 * time.Second},
		"from=yesterday":                                                {err: "RFC 3339"},
		"to=2026-11-07":                                                 {err: "RFC 3339"},
		"from=2026-11-07T12:00:00Z&to=2026-11-07T11:00:00Z":             {err: "before to"},
		"from=2026-09-01T00:00:00Z&to=2026-11-07T12:00:00Z":             {err: "31 days"},
		"bucket=1s&from=2026-11-06T12:00:00Z":                           {err: "too narrow"},
		"from=2026-11-07T11:35:00Z&to=2026-11-07T12:00:00.5Z&bucket=1s": {err: "too narrow"}, // 1,501 buckets, the last partial
		"bucket=500ms":                                                  {err: "whole number of seconds"},
		"bucket=1.5s":                                                   {err: "whole number of seconds"},
		"bucket=-1m":                                                    {err: "whole number of seconds"},
	} {
		q, err := url.ParseQuery(query)
		if err != nil {
			t.Fatal(err)
		}
		from, to, bucket, upToNow, msg := historyParams(q.Get, now, 5*time.Minute)
		switch {
		case want.err != "":
			if !strings.Contains(msg, want.err) {
				t.Errorf("%q: message %q, want one containing %q", query, msg, want.err)
			}
		case msg != "":
			t.Errorf("%q: %s", query, msg)
		case !from.Equal(want.from) || !to.Equal(want.to) || bucket != want.bucket || upToNow != want.upToNow:
			t.Errorf("%q: %v to %v by %v (up to now %v), want %v to %v by %v (%v)",
				query, from, to, bucket, upToNow, want.from, want.to, want.bucket, want.upToNow)
		}
	}
}

func TestPatientsFilter(t *testing.T) {
	for query, want := range map[string]struct {
		unassigned bool
		err        string
	}{
		"":                          {},
		"ward=ICU":                  {},
		"ward=":                     {},
		"unassigned=false":          {},
		"unassigned=false&ward=ICU": {},
		"unassigned=":               {},
		"unassigned=true":           {unassigned: true},
		"unassigned=true&ward=ICU":  {err: "can't be combined"},
		"ward=&unassigned=true":     {err: "can't be combined"},
		"unassigned=yes":            {err: "true or false"},
		"unassigned=1":              {err: "true or false"},
		"unassigned=TRUE&ward=ICU":  {err: "true or false"},
		"ward=%FF":                  {err: "UTF-8"},
		"ward=ICU%00":               {err: "UTF-8"},
	} {
		q, err := url.ParseQuery(query)
		if err != nil {
			t.Fatal(err)
		}
		unassigned, msg := patientsFilter(q)
		switch {
		case want.err != "":
			if !strings.Contains(msg, want.err) {
				t.Errorf("%q: message %q, want one containing %q", query, msg, want.err)
			}
		case msg != "":
			t.Errorf("%q: %s", query, msg)
		case unassigned != want.unassigned:
			t.Errorf("%q: unassigned %v, want %v", query, unassigned, want.unassigned)
		}
	}
}

func TestHistoryQueriesAreBounded(t *testing.T) {
	s := newStore(nil)
	for range maxHistoryQueries {
		s.historySlots <- struct{}{}
	}
	from, to := time.Now().Add(-time.Hour), time.Now()
	// The request's deadline comes first.
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.history(ctx, "pat-1", from, to, time.Minute, false, 0); !errors.Is(err, errBusy) {
		t.Errorf("with every slot taken, history() = %v, want errBusy", err)
	}
	// The slot wait's own limit comes first, well before the request's.
	s.slotWait = 50 * time.Millisecond
	start := time.Now()
	if _, err := s.history(t.Context(), "pat-1", from, to, time.Minute, false, 0); !errors.Is(err, errBusy) {
		t.Errorf("with every slot taken and no request deadline, history() = %v, want errBusy", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("waited %v for a slot, want about slotWait", d)
	}
	if len(s.historySlots) != maxHistoryQueries {
		t.Errorf("%d slots taken after giving up, want still %d (giving up mustn't take or free one)", len(s.historySlots), maxHistoryQueries)
	}
	w := httptest.NewRecorder()
	(&handlers{}).fail(w, httptest.NewRequestWithContext(t.Context(), "GET", "/", nil), errBusy, "patient")
	if w.Code != http.StatusServiceUnavailable || w.Header().Get("Retry-After") == "" {
		t.Errorf("errBusy = %d (Retry-After %q), want 503 with Retry-After", w.Code, w.Header().Get("Retry-After"))
	}
}

func TestPatientsLimit(t *testing.T) {
	for query, want := range map[string]int{
		"":           maxPatientsPage,
		"limit=1":    1,
		"limit=1000": 1000,
		"limit=0":    0,
		"limit=1001": 0,
		"limit=-5":   0,
		"limit=ten":  0,
		"limit=":     maxPatientsPage,
	} {
		q, err := url.ParseQuery(query)
		if err != nil {
			t.Fatal(err)
		}
		w := httptest.NewRecorder()
		n, ok := patientsLimit(w, q)
		if ok != (want != 0) || n != want {
			t.Errorf("%q: limit %d, %v; want %d", query, n, ok, want)
		}
		if !ok && (w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "invalid_limit")) {
			t.Errorf("%q: reply %d %s, want 400 invalid_limit", query, w.Code, w.Body)
		}
	}
}

func TestPatientCursorRoundTrips(t *testing.T) {
	// Even an empty ID gives a cursor, which isn't the first page's.
	for _, id := range []string{"sim-pat-00001", "it-api-pat-0000abcd", "pätient/1+2=3", ""} {
		c := patientCursor(id)
		if got, ok := parsePatientCursor(c); c == "" || !ok || got == nil || *got != id {
			t.Errorf("parsePatientCursor(patientCursor(%q) = %q) = %v, %v", id, c, got, ok)
		}
	}
	if id, ok := parsePatientCursor(""); !ok || id != nil {
		t.Errorf("an empty after = %v, %v; want the first page", id, ok)
	}
	unprefixed := base64.RawURLEncoding.EncodeToString([]byte("sim-pat-00001"))
	for _, v := range []string{"!!", unprefixed, unprefixed + "==", patientCursor("\xff"), patientCursor("pat\x00"), "c2lt LXBhdA"} {
		if _, ok := parsePatientCursor(v); ok {
			t.Errorf("parsePatientCursor(%q) accepted it", v)
		}
	}
}

func TestUnstorableTextIsRefusedBeforeTheDatabase(t *testing.T) {
	// Through the routes, with no store: a request that got as far as the
	// database would panic. A viewer's edit is refused for the role first,
	// as with any patient.
	mux, _ := routes(&handlers{now: time.Now}, testAuth(fixedStaff{"uid-1": viewer}), &live{}, newMetrics())
	tok := mint(t, time.Now(), nil)
	for _, c := range []struct {
		method, path string
		want         int
	}{
		{"GET", "/v1/patients/%FF", 404},
		{"GET", "/v1/patients/pat%00/thresholds", 404},
		{"GET", "/v1/patients/%C3/thresholds/changes", 404},
		{"GET", "/v1/patients/%FF/telemetry", 404},
		{"GET", "/v1/patients/%00/alerts", 404},
		{"PUT", "/v1/patients/%FF/thresholds/heart_rate/warning", 403},
		{"DELETE", "/v1/patients/%FF/thresholds/heart_rate/warning", 403},
	} {
		r := httptest.NewRequestWithContext(t.Context(), c.method, c.path, nil)
		r.Header.Set("Authorization", "Bearer "+tok)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("%s %s = %d %s, want %d", c.method, c.path, w.Code, w.Body, c.want)
		}
	}
	// The devices filter: refused before the store, which is nil here.
	for _, q := range []string{"patient=%FF", "patient=pat%00"} {
		w := httptest.NewRecorder()
		(&handlers{}).devices(w, httptest.NewRequestWithContext(t.Context(), "GET", "/v1/devices?"+q, nil))
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "invalid_filter") {
			t.Errorf("GET /v1/devices?%s = %d %s, want 400 invalid_filter", q, w.Code, w.Body)
		}
	}
}
