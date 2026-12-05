package promtest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// prometheus serves reply with code to every query.
func prometheus(t *testing.T, code int, reply string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			t.Errorf("path = %q, want /api/v1/query", r.URL.Path)
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(reply))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestQuery(t *testing.T) {
	for _, tt := range []struct {
		name, reply string
		want        float64
		ok          bool
	}{
		{"one series", `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1700000000,"42.5"]}]}}`, 42.5, true},
		{"none", `{"status":"success","data":{"resultType":"vector","result":[]}}`, 0, false},
	} {
		v, ok, err := Query(t.Context(), prometheus(t, http.StatusOK, tt.reply), "q")
		if err != nil || v != tt.want || ok != tt.ok {
			t.Errorf("%s: Query = %v, %v, %v, want %v, %v, nil", tt.name, v, ok, err, tt.want, tt.ok)
		}
	}
}

func TestQueryFailsOnErrors(t *testing.T) {
	for _, tt := range []struct {
		name  string
		code  int
		reply string
		want  string // in the error
	}{
		{"rejected", http.StatusBadRequest,
			`{"status":"error","errorType":"bad_data","error":"invalid parameter \"query\": 1:5: parse error"}`, "parse error"},
		{"error with 200", http.StatusOK, `{"status":"error","error":"something broke"}`, "something broke"},
		{"not JSON", http.StatusBadGateway, "<html>bad gateway</html>", "502"},
		{"two series", http.StatusOK,
			`{"status":"success","data":{"result":[{"value":[1,"1"]},{"value":[1,"2"]}]}}`, "2 series"},
		{"not a number", http.StatusOK, `{"status":"success","data":{"result":[{"value":[1,"x"]}]}}`, "invalid syntax"},
	} {
		_, ok, err := Query(t.Context(), prometheus(t, tt.code, tt.reply), "q")
		if err == nil || ok || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: Query = %v, %v, want an error containing %q", tt.name, ok, err, tt.want)
		}
	}
}

func TestQueryTimesOut(t *testing.T) {
	saved := client
	client = &http.Client{Timeout: 200 * time.Millisecond}
	t.Cleanup(func() { client = saved })
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) }) // runs first, so Close doesn't wait on the handler
	start := time.Now()
	if _, _, err := Query(t.Context(), srv.URL, "q"); err == nil {
		t.Fatal("Query of a hung Prometheus succeeded")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("Query of a hung Prometheus took %v, want about %v", took, client.Timeout)
	}
}

// TestMetricWaitsForAFreshSuccessfulScrape serves a scrape from before the
// call, then a later one that failed, then a later successful one: only the
// last is summed.
func TestMetricWaitsForAFreshSuccessfulScrape(t *testing.T) {
	saved := pollInterval
	pollInterval = time.Millisecond
	t.Cleanup(func() { pollInterval = saved })
	value := func(v string) string {
		return `{"status":"success","data":{"result":[{"value":[1,"` + v + `"]}]}}`
	}
	// Prometheus's clock reads 100 at the call.
	scrapes := []struct{ at, up string }{{"90", "1"}, {"110", "0"}, {"120", "1"}}
	var mu sync.Mutex
	scrape, summedAt := -1, -1
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch q := r.URL.Query().Get("query"); q {
		case "vector(time())":
			_, _ = w.Write([]byte(value("100")))
		case `min(timestamp(up{job="j"}))`:
			scrape = min(scrape+1, len(scrapes)-1)
			_, _ = w.Write([]byte(value(scrapes[scrape].at)))
		case `min(up{job="j"})`:
			_, _ = w.Write([]byte(value(scrapes[scrape].up)))
		case "sum(s)":
			summedAt = scrape
			_, _ = w.Write([]byte(value("7")))
		default:
			t.Errorf("unexpected query %q", q)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)
	v := Metric(t, srv.URL, "j", "s")
	mu.Lock()
	defer mu.Unlock()
	if v != 7 || summedAt != len(scrapes)-1 {
		t.Errorf("Metric = %v, summed after scrape %d, want 7 after scrape %d", v, summedAt, len(scrapes)-1)
	}
}
