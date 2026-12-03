package api

import (
	"context"
	"math"
	"net/url"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/workers/workerstest"
)

// cleanWard deletes ward's rules and recorded changes after the test.
func (s stack) cleanWard(t *testing.T, ward string) {
	t.Helper()
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, `DELETE FROM thresholds WHERE ward = $1`, ward)
		_, _ = s.db.Exec(ctx, `DELETE FROM threshold_changes WHERE ward = $1`, ward)
	})
}

// moveWard puts patient on ward.
func (s stack) moveWard(t *testing.T, patient, ward string) {
	t.Helper()
	if _, err := s.db.Exec(t.Context(), `UPDATE patients SET ward = $2 WHERE id = $1`, patient, ward); err != nil {
		t.Fatal(err)
	}
}

// TestIntegrationWardThresholds checks ward defaults (#46): resolution
// patient, then ward, then global; the ward endpoints and their audit trail;
// and a patient's rules following them between wards.
func TestIntegrationWardThresholds(t *testing.T) {
	s := integrationStack(t)
	patient, ward, _ := s.testPatient(t)
	other, otherWard, _ := s.testPatient(t)
	s.cleanWard(t, ward)
	srv := s.apiServer(t)
	listener, err := pgx.Connect(t.Context(), s.dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	if _, err := listener.Exec(t.Context(), "LISTEN "+thresholdsChannel); err != nil {
		t.Fatal(err)
	}
	wait := func(d time.Duration) bool {
		ctx, cancel := context.WithTimeout(t.Context(), d)
		defer cancel()
		_, err := listener.WaitForNotification(ctx)
		return err == nil
	}
	notified := func() bool { return wait(2 * time.Second) }
	rules := func(path string) map[string]Threshold {
		t.Helper()
		var out struct{ Thresholds []Threshold }
		if code := call(t, srv, "uid-v", "GET", path, "", &out); code != 200 {
			t.Fatalf("GET %s = %d", path, code)
		}
		m := map[string]Threshold{}
		for _, th := range out.Thresholds {
			m[th.Metric+"/"+th.Severity] = th
		}
		return m
	}
	// val reads a bound, as NaN if it's null, so a missing one fails the
	// comparison instead of panicking.
	val := func(p *float64) float64 {
		if p == nil {
			return math.NaN()
		}
		return *p
	}
	wardPath := "/v1/wards/" + url.PathEscape(ward)
	spo2 := func(path string) (string, float64) {
		t.Helper()
		r := rules(path)["spo2/critical"]
		if r.MinValue == nil {
			t.Fatalf("%s: SpO2 critical has no min: %+v", path, r)
		}
		return r.Source, *r.MinValue
	}

	if src, lo := spo2(wardPath + "/thresholds"); src != "default" || lo != 90 {
		t.Fatalf("ward rules before any edit: SpO2 %s %v, want the default 90", src, lo)
	}

	// Only clinicians set ward defaults, and each change is announced.
	edit := wardPath + "/thresholds/spo2/critical"
	if code := call(t, srv, "uid-v", "PUT", edit, `{"min_value": 92, "max_value": null}`, nil); code != 403 {
		t.Errorf("a viewer's ward PUT = %d, want 403", code)
	}
	var set Threshold
	if code := call(t, srv, "uid-c", "PUT", edit, `{"min_value": 92, "max_value": null, "expected_min": 90, "expected_max": null}`, &set); code != 200 || set.Source != "ward" || val(set.MinValue) != 92 || set.WindowSeconds != 0 {
		t.Fatalf("ward PUT = %d %+v, want the ward's rule with the default's window", code, set)
	}
	if !notified() {
		t.Error("no notification after a ward PUT")
	}
	if src, lo := spo2(wardPath + "/thresholds"); src != "ward" || lo != 92 {
		t.Errorf("ward rules after the PUT: SpO2 %s %v, want ward 92", src, lo)
	}
	if src, lo := spo2("/v1/patients/" + patient + "/thresholds"); src != "ward" || lo != 92 {
		t.Errorf("patient on the ward: SpO2 %s %v, want ward 92", src, lo)
	}
	if src, lo := spo2("/v1/patients/" + other + "/thresholds"); src != "default" || lo != 90 {
		t.Errorf("patient on another ward: SpO2 %s %v, want the default 90", src, lo)
	}
	if got := rules("/v1/patients/" + patient + "/thresholds")["heart_rate/critical"]; got.Source != "default" {
		t.Errorf("a rule the ward didn't set: source %q, want default", got.Source)
	}

	// A patient's override replaces the ward's, and resetting it brings the
	// ward's back; the audit records the ward's bounds as what was replaced.
	own := "/v1/patients/" + patient + "/thresholds/spo2/critical"
	if code := call(t, srv, "uid-c", "PUT", own, `{"min_value": 88, "max_value": null, "expected_min": 92, "expected_max": null}`, nil); code != 200 {
		t.Fatalf("patient PUT = %d", code)
	}
	if src, lo := spo2("/v1/patients/" + patient + "/thresholds"); src != "override" || lo != 88 {
		t.Errorf("after the patient's override: SpO2 %s %v, want override 88", src, lo)
	}
	var reset Threshold
	if code := call(t, srv, "uid-c", "DELETE", own+"?expected_min=88&expected_max=null", "", &reset); code != 200 || reset.Source != "ward" || val(reset.MinValue) != 92 {
		t.Errorf("patient DELETE = %d %+v, want the ward's 92 back in force", code, reset)
	}
	var patientChanges struct{ Changes []ThresholdChange }
	call(t, srv, "uid-v", "GET", "/v1/patients/"+patient+"/thresholds/changes", "", &patientChanges)
	if c := patientChanges.Changes; len(c) != 2 || val(c[1].OldMin) != 92 || val(c[0].NewMin) != 92 {
		t.Errorf("patient changes = %+v, want set (from the ward's 92) then reset (to it)", c)
	}

	// The patient's rules follow them between wards, and the move is
	// announced, so the workers reload at once.
	for wait(200 * time.Millisecond) { // drop any notification still queued
	}
	s.moveWard(t, other, ward)
	if !notified() {
		t.Error("no notification when a patient moved ward")
	}
	if src, lo := spo2("/v1/patients/" + other + "/thresholds"); src != "ward" || lo != 92 {
		t.Errorf("after moving onto the ward: SpO2 %s %v, want ward 92", src, lo)
	}
	s.moveWard(t, other, otherWard)
	if src, lo := spo2("/v1/patients/" + other + "/thresholds"); src != "default" || lo != 90 {
		t.Errorf("after moving back: SpO2 %s %v, want the default 90", src, lo)
	}

	// A patient on no ward gets the global defaults, and their overrides set
	// and reset against them.
	if _, err := s.db.Exec(t.Context(), `UPDATE patients SET ward = NULL WHERE id = $1`, other); err != nil {
		t.Fatal(err)
	}
	if src, lo := spo2("/v1/patients/" + other + "/thresholds"); src != "default" || lo != 90 {
		t.Errorf("patient on no ward: SpO2 %s %v, want the default 90", src, lo)
	}
	noWard := "/v1/patients/" + other + "/thresholds/spo2/critical"
	if code := call(t, srv, "uid-c", "PUT", noWard, `{"min_value": 89, "max_value": null, "expected_min": 90, "expected_max": null}`, &set); code != 200 || set.Source != "override" || val(set.MinValue) != 89 {
		t.Errorf("override for a patient on no ward = %d %+v, want override 89", code, set)
	}
	if code := call(t, srv, "uid-c", "DELETE", noWard+"?expected_min=89&expected_max=null", "", &reset); code != 200 || reset.Source != "default" || val(reset.MinValue) != 90 {
		t.Errorf("reset for a patient on no ward = %d %+v, want the default 90", code, reset)
	}

	// The ward's own trail, then a reset back to the global default.
	var wardChanges struct{ Changes []ThresholdChange }
	if code := call(t, srv, "uid-v", "GET", wardPath+"/thresholds/changes", "", &wardChanges); code != 200 ||
		len(wardChanges.Changes) != 1 || wardChanges.Changes[0].Action != "set" || val(wardChanges.Changes[0].OldMin) != 90 || val(wardChanges.Changes[0].NewMin) != 92 {
		t.Errorf("ward changes = %d %+v, want one set from 90 to 92", code, wardChanges.Changes)
	}
	if code := call(t, srv, "uid-c", "DELETE", edit+"?expected_min=92&expected_max=null", "", &reset); code != 200 || reset.Source != "default" || val(reset.MinValue) != 90 {
		t.Errorf("ward DELETE = %d %+v, want the default 90", code, reset)
	}
	if code := call(t, srv, "uid-c", "DELETE", edit+"?expected_min=90&expected_max=null", "", nil); code != 404 {
		t.Errorf("a second ward DELETE = %d, want 404", code)
	}
	if src, lo := spo2("/v1/patients/" + patient + "/thresholds"); src != "default" || lo != 90 {
		t.Errorf("after the ward reset: SpO2 %s %v, want the default 90", src, lo)
	}

	// Wards with no patients can't get rules; unknown wards are 404.
	empty := "/v1/wards/it-api-no-such-ward"
	if code := call(t, srv, "uid-c", "PUT", empty+"/thresholds/spo2/critical", `{"min_value": 92, "max_value": null, "expected_min": 90, "expected_max": null}`, nil); code != 404 {
		t.Errorf("PUT on a ward with no patients = %d, want 404", code)
	}
	for _, path := range []string{empty + "/thresholds", empty + "/thresholds/changes"} {
		if code := call(t, srv, "uid-v", "GET", path, "", nil); code != 404 {
			t.Errorf("GET %s = %d, want 404", path, code)
		}
	}
	if code := call(t, srv, "uid-c", "PUT", wardPath+"/thresholds/spo2/critical", `{"min_value": 101, "max_value": null}`, nil); code != 400 {
		t.Errorf("an implausible ward bound = %d, want 400", code)
	}
}

// TestIntegrationWorkersApplyWardDefaults checks the stream workers judge a
// ward's patients by its defaults soon after a ward edit, and a patient by
// their new ward's soon after they move (#46).
func TestIntegrationWorkersApplyWardDefaults(t *testing.T) {
	s := integrationStack(t)
	if os.Getenv("WORKERS_TEST_PROMETHEUS_URL") == "" {
		t.Skip("WORKERS_TEST_PROMETHEUS_URL isn't set; the workers aren't part of this run")
	}
	patient, ward, device := s.testPatient(t)
	mover, _, moverDevice := s.testPatient(t)
	s.cleanWard(t, ward)
	// The running workers get the frames too (#106). Registered after the
	// ward's cleanup, so that runs once they've caught up.
	workerstest.ForgetDevices(t, s.env, device, moverDevice)
	srv := s.apiServer(t)
	ends, err := kadm.NewClient(s.kafka).ListEndOffsets(t.Context(), alertsTopic)
	if err != nil {
		t.Fatal(err)
	}
	from := map[string]map[int32]kgo.Offset{alertsTopic: {}}
	ends.Each(func(o kadm.ListedOffset) { from[alertsTopic][o.Partition] = kgo.NewOffset().At(o.Offset) })
	alerts, err := kgo.NewClient(append(slices.Clip(s.auth), kgo.SeedBrokers(s.brokers...), kgo.ConsumePartitions(from))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(alerts.Close)
	// send produces a frame with SpO2 92: above the default 90, below the
	// ward's 95.
	send := func(patient, device string) {
		t.Helper()
		f := liveFrame(patient, 1)
		f.DeviceId, f.Spo2Percent = device, proto.Float64(92)
		b, err := proto.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Topic: telemetryTopic, Key: []byte(patient), Value: b}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	awaitAlert := func(patient, why string) {
		t.Helper()
		start := time.Now()
		deadline := start.Add(8 * time.Second)
		for time.Now().Before(deadline) {
			ctx, cancel := context.WithDeadline(t.Context(), deadline)
			fetches := alerts.PollFetches(ctx)
			cancel()
			var got *pulsesyncv1.Alert
			fetches.EachRecord(func(r *kgo.Record) {
				var a pulsesyncv1.Alert
				if proto.Unmarshal(r.Value, &a) == nil && a.GetPatientId() == patient && a.GetSeverity() == pulsesyncv1.Severity_SEVERITY_CRITICAL {
					got = &a
				}
			})
			if got != nil {
				if got.GetMetric() != pulsesyncv1.Metric_METRIC_SPO2 || got.GetThreshold() != 95 {
					t.Errorf("%s: alert = %v, want SpO2 92 below the ward's 95", why, got)
				}
				return
			}
		}
		t.Fatalf("%s: no critical alert under the ward's bound within 8 s: the workers didn't reload", why)
	}

	if code := call(t, srv, "uid-c", "PUT", "/v1/wards/"+url.PathEscape(ward)+"/thresholds/spo2/critical", `{"min_value": 95, "max_value": null, "expected_min": 90, "expected_max": null}`, nil); code != 200 {
		t.Fatalf("ward PUT = %d", code)
	}
	// Well inside the workers' 30 s interval reload.
	time.Sleep(time.Second)
	send(patient, device)
	awaitAlert(patient, "after the ward edit")

	s.moveWard(t, mover, ward)
	time.Sleep(time.Second)
	send(mover, moverDevice)
	awaitAlert(mover, "after moving onto the ward")
}
