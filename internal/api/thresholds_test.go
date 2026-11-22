package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func ptr(v float64) *float64 { return &v }

func TestParseEditExpectation(t *testing.T) {
	at := time.Date(2026, 11, 20, 9, 30, 0, 123456000, time.UTC)
	for body, want := range map[string]struct {
		bounds *bounds
		at     *time.Time
		err    string
	}{
		`{"min_value": 92, "max_value": null}`:                                                       {},
		`{"min_value": 92, "max_value": null, "expected_min": 90, "expected_max": null}`:             {bounds: &bounds{ptr(90), nil}},
		`{"min_value": 92, "max_value": null, "expected_min": null, "expected_max": 100.5}`:          {bounds: &bounds{nil, ptr(100.5)}},
		`{"min_value": 92, "max_value": null, "expected_updated_at": "2026-11-20T09:30:00.123456Z"}`: {at: &at},
		`{"min_value": 92, "max_value": null, "expected_min": 90, "expected_max": null, "expected_updated_at": "2026-11-20T09:30:00.123456Z"}`: {
			bounds: &bounds{ptr(90), nil}, at: &at,
		},
		`{"min_value": 92, "max_value": null, "expected_min": 90}`:                         {err: "given together"},
		`{"min_value": 92, "max_value": null, "expected_max": null}`:                       {err: "given together"},
		`{"min_value": 92, "max_value": null, "expected_min": "90", "expected_max": null}`: {err: "numbers or null"},
		`{"min_value": 92, "max_value": null, "expected_updated_at": "yesterday"}`:         {err: "RFC 3339"},
		`{"min_value": 92, "max_value": null, "expected_updated_at": null}`:                {err: "left out"},
		`{"min_value": 92, "max_value": null, "Expected_Min": 91, "Expected_Max": null}`:   {err: "isn't a field"},
		`{"min_value": 92, "max_value": null, "Expected_Updated_At": null}`:                {err: "isn't a field"},
		`{"Min_Value": 92, "max_value": null, "min_value": 92}`:                            {err: "isn't a field"},
		`{"min_value": 92, "max_value": null, "expected_window": 0}`:                       {err: "isn't a field"},
	} {
		e, err := parseEdit(strings.NewReader(body), "SPO2")
		if want.err != "" {
			if err == nil || !strings.Contains(err.Error(), want.err) {
				t.Errorf("%s: error %v, want one containing %q", body, err, want.err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", body, err)
			continue
		}
		if !sameBounds(e.expect.bounds, want.bounds) || !sameTime(e.expect.updatedAt, want.at) {
			t.Errorf("%s: expectation %+v, want bounds %+v at %v", body, e.expect, want.bounds, want.at)
		}
	}
}

func TestParseExpectation(t *testing.T) {
	at := time.Date(2026, 11, 20, 9, 30, 0, 123456000, time.UTC)
	for query, want := range map[string]struct {
		bounds *bounds
		at     *time.Time
		err    string
	}{
		"":                                    {},
		"expected_min=90&expected_max=null":   {bounds: &bounds{ptr(90), nil}},
		"expected_min=null&expected_max=39.5": {bounds: &bounds{nil, ptr(39.5)}},
		"expected_updated_at=2026-11-20T09:30:00.123456Z":                                   {at: &at},
		"expected_updated_at=2026-11-20T04:30:00.123456-05:00":                              {at: &at},
		"expected_min=90&expected_max=null&expected_updated_at=2026-11-20T09:30:00.123456Z": {bounds: &bounds{ptr(90), nil}, at: &at},
		"expected_min=90":                                   {err: "given together"},
		"expected_max=null":                                 {err: "given together"},
		"expected_min=&expected_max=null":                   {err: "expected_min must be a number or null"},
		"expected_min=ninety&expected_max=null":             {err: "expected_min must be a number or null"},
		"expected_min=NaN&expected_max=null":                {err: "expected_min must be a number or null"},
		"expected_min=90&expected_max=Inf":                  {err: "expected_max must be a number or null"},
		"expected_min=90&expected_min=91&expected_max=null": {err: "more than once"},
		"expected_updated_at=2026-11-20":                    {err: "RFC 3339"},
	} {
		q, err := url.ParseQuery(query)
		if err != nil {
			t.Fatal(err)
		}
		e, err := parseExpectation(q)
		if want.err != "" {
			if err == nil || !strings.Contains(err.Error(), want.err) {
				t.Errorf("%q: error %v, want one containing %q", query, err, want.err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", query, err)
			continue
		}
		if !sameBounds(e.bounds, want.bounds) || !sameTime(e.updatedAt, want.at) {
			t.Errorf("%q: expectation %+v, want bounds %+v at %v", query, e, want.bounds, want.at)
		}
	}
}

func TestExpectationCheck(t *testing.T) {
	at := time.Date(2026, 11, 20, 9, 30, 0, 123456000, time.UTC)
	later := at.Add(time.Microsecond)
	cur := bounds{ptr(90), nil}
	for name, c := range map[string]struct {
		e     expectation
		stale bool
	}{
		"nothing expected":             {expectation{}, false},
		"bounds match":                 {expectation{bounds: &bounds{ptr(90), nil}}, false},
		"updated_at matches":           {expectation{updatedAt: &at}, false},
		"both match":                   {expectation{bounds: &bounds{ptr(90), nil}, updatedAt: &at}, false},
		"min differs":                  {expectation{bounds: &bounds{ptr(91), nil}}, true},
		"min expected none":            {expectation{bounds: &bounds{nil, nil}}, true},
		"max expected, there's none":   {expectation{bounds: &bounds{ptr(90), ptr(100)}}, true},
		"updated_at differs":           {expectation{updatedAt: &later}, true},
		"bounds match, updated_at not": {expectation{bounds: &bounds{ptr(90), nil}, updatedAt: &later}, true},
	} {
		err := c.e.check(cur, at)
		if got := err != nil; got != c.stale {
			t.Errorf("%s: check = %v, want stale %v", name, err, c.stale)
		}
	}
	if err := (expectation{bounds: &bounds{nil, ptr(150)}}).check(bounds{ptr(40), ptr(150)}, at); err == nil {
		t.Error("a missing min_value matched one of 40")
	}
}

func TestStaleThresholdReply(t *testing.T) {
	for cur, want := range map[bounds]string{
		{ptr(85), nil}:        "it now alerts below 85.",
		{nil, ptr(120)}:       "it now alerts above 120.",
		{ptr(40), ptr(150.5)}: "it now alerts below 40 and above 150.5.",
	} {
		rec := httptest.NewRecorder()
		(&handlers{}).fail(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/", nil), &staleError{cur: cur}, "patient")
		var body struct{ Error, Message string }
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if rec.Code != http.StatusConflict || body.Error != "stale_threshold" || !strings.Contains(body.Message, want) {
			t.Errorf("reply = %d %+v, want 409 stale_threshold saying %q", rec.Code, body, want)
		}
	}
}

func sameBounds(a, b *bounds) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return sameBound(a.min, b.min) && sameBound(a.max, b.max)
}

func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}
