// Package promtest queries the Prometheus of the stack from `make up` for the
// integration tests, which read the services' metrics through it: no metrics
// port is published, so the services can be scaled (#66).
package promtest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"testing"
	"time"
)

// client bounds each query, so a hung Prometheus fails the test instead of
// blocking it until `go test`'s own timeout. A variable for the tests.
var client = &http.Client{Timeout: 5 * time.Second}

// pollInterval is how often Metric checks for a new scrape. A variable for
// the tests.
var pollInterval = 500 * time.Millisecond

// Query runs an instant PromQL query against the Prometheus at promURL that
// returns at most one series, and returns its value; ok is false if it
// returned none. A query Prometheus rejects is an error carrying its message.
func Query(ctx context.Context, promURL, q string) (v float64, ok bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, promURL+"/api/v1/query?query="+url.QueryEscape(q), nil)
	if err != nil {
		return 0, false, err
	}
	resp, err := client.Do(req) //nolint:gosec // test URL from the environment
	if err != nil {
		return 0, false, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return 0, false, err
	}
	var body struct {
		Status string `json:"status"`
		Error  string `json:"error"`
		Data   struct {
			Result []struct {
				Value [2]any `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(b, &body); err != nil {
		if resp.StatusCode != http.StatusOK {
			return 0, false, fmt.Errorf("query %s: Prometheus replied %s", q, resp.Status)
		}
		return 0, false, fmt.Errorf("query %s: %w", q, err)
	}
	if resp.StatusCode != http.StatusOK || body.Status != "success" {
		return 0, false, fmt.Errorf("query %s: Prometheus replied %s: %s", q, resp.Status, body.Error)
	}
	switch len(body.Data.Result) {
	case 0:
		return 0, false, nil
	case 1:
	default:
		return 0, false, fmt.Errorf("query %s returned %d series, want one", q, len(body.Data.Result))
	}
	str, _ := body.Data.Result[0].Value[1].(string)
	v, err = strconv.ParseFloat(str, 64)
	if err != nil {
		return 0, false, fmt.Errorf("query %s: %w", q, err)
	}
	return v, true, nil
}

// Metric returns sample, a PromQL selector, summed over the instances of job
// that Prometheus scrapes (0 if absent), as of a successful scrape of each
// that started after the call: so it counts everything they did before it. A
// failed scrape marks its instance's series stale, leaving them out of the
// sum, so Metric waits for the next one. The instances must stay the same for
// the length of a test: one Prometheus hasn't found yet isn't counted, and
// one removed takes its counts with it.
func Metric(t testing.TB, promURL, job, sample string) float64 {
	t.Helper()
	// Prometheus's clock, which its scrape times are on, not this machine's
	// (Docker may run in a VM whose clock drifts).
	since, ok, err := Query(t.Context(), promURL, "vector(time())")
	if err != nil || !ok {
		t.Fatalf("no time from Prometheus (error: %v)", err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		// The oldest of the instances' last scrapes.
		scraped, ok, err := Query(t.Context(), promURL, `min(timestamp(up{job="`+job+`"}))`)
		if err != nil {
			t.Fatal(err)
		}
		if ok && scraped > since {
			v, _, err := Query(t.Context(), promURL, "sum("+sample+")")
			if err != nil {
				t.Fatal(err)
			}
			// Checked after the sum, so a scrape that failed before it is
			// seen here.
			up, ok, err := Query(t.Context(), promURL, `min(up{job="`+job+`"})`)
			if err != nil {
				t.Fatal(err)
			}
			if ok && up == 1 {
				return v
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("Prometheus hasn't scraped every %s instance successfully in 30 s", job)
		}
		time.Sleep(pollInterval)
	}
}
