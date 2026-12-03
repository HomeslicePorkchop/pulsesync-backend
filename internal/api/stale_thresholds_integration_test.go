package api

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// TestIntegrationStaleThresholdEdits checks conditional edits (#47): a PUT or
// DELETE whose expected values don't match the rule in force is 409
// stale_threshold and changes nothing, records nothing; one that matches goes
// ahead as before; one without expected values is 400 (#76). For patients
// and wards.
func TestIntegrationStaleThresholdEdits(t *testing.T) {
	s := integrationStack(t)
	patient, ward, _ := s.testPatient(t)
	s.cleanWard(t, ward)
	srv := s.apiServer(t)

	// send is call, also returning the error code of a failed request.
	send := func(method, path, body string, out any) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, srv.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token(t, "uid-c"))
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		if resp.StatusCode >= 300 {
			var e struct{ Error string }
			_ = json.Unmarshal(b, &e)
			return resp.StatusCode, e.Error
		}
		if out != nil {
			if err := json.Unmarshal(b, out); err != nil {
				t.Fatalf("%s %s: %v in %s", method, path, err, b)
			}
		}
		return resp.StatusCode, ""
	}
	rule := func(path string) Threshold {
		t.Helper()
		var out struct{ Thresholds []Threshold }
		if code := call(t, srv, "uid-v", "GET", path, "", &out); code != 200 {
			t.Fatalf("GET %s = %d", path, code)
		}
		for _, th := range out.Thresholds {
			if th.Metric == "spo2" && th.Severity == "critical" {
				return th
			}
		}
		t.Fatalf("GET %s has no spo2/critical rule", path)
		return Threshold{}
	}
	audits := func() int {
		t.Helper()
		var n int
		if err := s.db.QueryRow(t.Context(), `SELECT count(*) FROM threshold_changes WHERE patient_id = $1 OR ward = $2`,
			patient, ward).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	at := func(th Threshold) string { return th.UpdatedAt.Format(time.RFC3339Nano) }
	// stale sends an edit expected to be refused, and checks it changed
	// nothing at rulePath and recorded nothing.
	stale := func(what, method, path, body, rulePath string) {
		t.Helper()
		before, n := rule(rulePath), audits()
		if code, e := send(method, path, body, nil); code != 409 || e != "stale_threshold" {
			t.Errorf("%s = %d %q, want 409 stale_threshold", what, code, e)
		}
		if after := rule(rulePath); !after.UpdatedAt.Equal(before.UpdatedAt) || after.Source != before.Source {
			t.Errorf("%s changed the rule: %+v, was %+v", what, after, before)
		}
		if got := audits(); got != n {
			t.Errorf("%s recorded %d changes", what, got-n)
		}
	}

	pRules, pPath := "/v1/patients/"+patient+"/thresholds", "/v1/patients/"+patient+"/thresholds/spo2/critical"
	def := rule(pRules)
	if def.Source != "default" || *def.MinValue != 90 || def.MaxValue != nil {
		t.Fatalf("spo2/critical = %+v, want the default (90, none)", def)
	}

	// A patient's override, from the default.
	stale("a PUT expecting min 91", "PUT", pPath, `{"min_value": 92, "max_value": null, "expected_min": 91, "expected_max": null}`, pRules)
	stale("a PUT expecting max 100", "PUT", pPath, `{"min_value": 92, "max_value": null, "expected_min": 90, "expected_max": 100}`, pRules)
	stale("a PUT expecting another updated_at", "PUT", pPath,
		`{"min_value": 92, "max_value": null, "expected_updated_at": "`+def.UpdatedAt.Add(-time.Second).Format(time.RFC3339Nano)+`"}`, pRules)
	var o1 Threshold
	if code, e := send("PUT", pPath, `{"min_value": 92, "max_value": null, "expected_min": 90, "expected_max": null, "expected_updated_at": "`+at(def)+`"}`, &o1); code != 200 ||
		o1.Source != "override" || *o1.MinValue != 92 {
		t.Fatalf("a matching PUT = %d %q %+v, want the override in force", code, e, o1)
	}
	// From a page loaded before it.
	stale("a PUT from the default, overridden since", "PUT", pPath, `{"min_value": 88, "max_value": null, "expected_min": 90, "expected_max": null}`, pRules)
	stale("a PUT from the default's updated_at, overridden since", "PUT", pPath,
		`{"min_value": 88, "max_value": null, "expected_updated_at": "`+at(def)+`"}`, pRules)

	// A reset of an override that changed meanwhile.
	var o2 Threshold
	if code, e := send("PUT", pPath, `{"min_value": 93, "max_value": null, "expected_min": 92, "expected_max": null}`, &o2); code != 200 || *o2.MinValue != 93 {
		t.Fatalf("a second matching PUT = %d %q %+v", code, e, o2)
	}
	stale("a DELETE expecting the earlier override", "DELETE", pPath+"?expected_min=92&expected_max=null", "", pRules)
	stale("a DELETE expecting the earlier override's updated_at", "DELETE", pPath+"?expected_updated_at="+url.QueryEscape(at(o1)), "", pRules)
	if code, e := send("DELETE", pPath+"?expected_min=90", "", nil); code != 400 || e != "invalid_threshold" {
		t.Errorf("a DELETE with expected_min alone = %d %q, want 400 invalid_threshold", code, e)
	}
	var reset Threshold
	if code, e := send("DELETE", pPath+"?expected_min=93&expected_max=null&expected_updated_at="+url.QueryEscape(at(o2)), "", &reset); code != 200 ||
		reset.Source != "default" || *reset.MinValue != 90 {
		t.Errorf("a matching DELETE = %d %q %+v, want the default back", code, e, reset)
	}
	if code, _ := send("DELETE", pPath+"?expected_min=93&expected_max=null", "", nil); code != 404 {
		t.Errorf("a DELETE of an override already reset = %d, want 404", code)
	}

	// A ward's default.
	wRules, wPath := "/v1/wards/"+url.PathEscape(ward)+"/thresholds", "/v1/wards/"+url.PathEscape(ward)+"/thresholds/spo2/critical"
	stale("a ward PUT expecting min 91", "PUT", wPath, `{"min_value": 91, "max_value": null, "expected_min": 91, "expected_max": null}`, wRules)
	var w1 Threshold
	if code, e := send("PUT", wPath, `{"min_value": 91, "max_value": null, "expected_min": 90, "expected_max": null}`, &w1); code != 200 ||
		w1.Source != "ward" || *w1.MinValue != 91 {
		t.Fatalf("a matching ward PUT = %d %q %+v", code, e, w1)
	}
	// A patient's edit from their ward's rule, which changed since.
	var w2 Threshold
	if code, e := send("PUT", wPath, `{"min_value": 89, "max_value": null, "expected_updated_at": "`+at(w1)+`"}`, &w2); code != 200 || *w2.MinValue != 89 {
		t.Fatalf("a second matching ward PUT = %d %q %+v", code, e, w2)
	}
	stale("a patient PUT from the ward's earlier rule", "PUT", pPath, `{"min_value": 92, "max_value": null, "expected_min": 91, "expected_max": null}`, pRules)
	stale("a ward DELETE expecting the earlier rule", "DELETE", wPath+"?expected_min=91&expected_max=null", "", wRules)
	if code, e := send("DELETE", wPath+"?expected_min=89&expected_max=null", "", nil); code != 200 {
		t.Errorf("a matching ward DELETE = %d %q", code, e)
	}

	// Without expected values, an edit is refused, and changes nothing (#76).
	for _, edit := range []struct{ method, path, body string }{
		{"PUT", pPath, `{"min_value": 92, "max_value": null}`},
		{"DELETE", pPath, ""},
		{"PUT", wPath, `{"min_value": 92, "max_value": null}`},
		{"DELETE", wPath, ""},
	} {
		if code, e := send(edit.method, edit.path, edit.body, nil); code != 400 || e != "invalid_threshold" {
			t.Errorf("%s %s without expected values = %d %q, want 400 invalid_threshold", edit.method, edit.path, code, e)
		}
	}

	// Three patient changes and three ward changes went through.
	if n := audits(); n != 6 {
		t.Errorf("%d changes recorded, want 6", n)
	}
}

// TestIntegrationThresholdEditsAsTheDashboardSends checks edits made as the
// dashboard makes them (#76): every expected value copied verbatim from the
// rule as GET returned it, updated_at included, for a rule still at the
// global default and for the override or ward rule that replaced it.
func TestIntegrationThresholdEditsAsTheDashboardSends(t *testing.T) {
	s := integrationStack(t)
	patient, ward, _ := s.testPatient(t)
	s.cleanWard(t, ward)
	srv := s.apiServer(t)

	// loaded returns the spo2/critical rule's fields at path, as sent.
	loaded := func(path string) map[string]json.RawMessage {
		t.Helper()
		var out struct{ Thresholds []map[string]json.RawMessage }
		if code := call(t, srv, "uid-v", "GET", path, "", &out); code != 200 {
			t.Fatalf("GET %s = %d", path, code)
		}
		for _, th := range out.Thresholds {
			if string(th["metric"]) == `"spo2"` && string(th["severity"]) == `"critical"` {
				return th
			}
		}
		t.Fatalf("GET %s has no spo2/critical rule", path)
		return nil
	}
	// put saves min 92 over rule, and del resets it, both expecting it.
	put := func(path string, rule map[string]json.RawMessage) int {
		t.Helper()
		body := `{"min_value": 92, "max_value": null, "expected_min": ` + string(rule["min_value"]) +
			`, "expected_max": ` + string(rule["max_value"]) + `, "expected_updated_at": ` + string(rule["updated_at"]) + `}`
		return call(t, srv, "uid-c", "PUT", path, body, nil)
	}
	del := func(path string, rule map[string]json.RawMessage) int {
		t.Helper()
		var at string
		if err := json.Unmarshal(rule["updated_at"], &at); err != nil {
			t.Fatal(err)
		}
		q := url.Values{"expected_min": {string(rule["min_value"])}, "expected_max": {string(rule["max_value"])}, "expected_updated_at": {at}}
		return call(t, srv, "uid-c", "DELETE", path+"?"+q.Encode(), "", nil)
	}

	for _, scope := range []struct{ rules, edit, source string }{
		{"/v1/patients/" + patient + "/thresholds", "/v1/patients/" + patient + "/thresholds/spo2/critical", `"override"`},
		{"/v1/wards/" + url.PathEscape(ward) + "/thresholds", "/v1/wards/" + url.PathEscape(ward) + "/thresholds/spo2/critical", `"ward"`},
	} {
		def := loaded(scope.rules)
		if string(def["source"]) != `"default"` {
			t.Fatalf("%s: spo2/critical source %s, want the default", scope.rules, def["source"])
		}
		if code := put(scope.edit, def); code != 200 {
			t.Errorf("PUT %s from the default as loaded = %d, want 200", scope.edit, code)
		}
		own := loaded(scope.rules)
		if string(own["source"]) != scope.source || string(own["min_value"]) != "92" {
			t.Fatalf("%s after the PUT: %s %s, want %s 92", scope.rules, own["source"], own["min_value"], scope.source)
		}
		if code := del(scope.edit, own); code != 200 {
			t.Errorf("DELETE %s of the rule as loaded = %d, want 200", scope.edit, code)
		}
	}
}
