package workers

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

var (
	spo2Critical = Rule{Metric: SpO2, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL, Min: proto.Float64(90)}
	hrWarning    = Rule{Metric: HeartRate, Severity: pulsesyncv1.Severity_SEVERITY_WARNING, Min: proto.Float64(50), Max: proto.Float64(120), Window: 30 * time.Second}
)

// fixedRules gives every patient the same rules.
type fixedRules []Rule

func (r fixedRules) forPatient(string) []Rule { return r }

// testRules returns a rules engine over rs whose conditions are tracked in
// memory, simplified from claimScript (tested against Redis in the
// integration tests): a claim is granted if it opens the condition or the
// condition holds the same alert ID.
func testRules(rs []Rule, read func(context.Context, []windowQuery) ([][]Sample, error)) *rules {
	open := map[string]string{}
	return &rules{
		thresholds: fixedRules(rs),
		read:       read,
		ids:        alertIDs{key: []byte("test key")},
		claim: func(_ context.Context, claims []claim, _ claimPolicy) ([]granted, error) {
			send := make([]granted, len(claims))
			for i, c := range claims {
				prev, ok := open[c.key]
				if !ok {
					open[c.key] = c.alertID
				}
				send[i] = granted{ok: !ok || prev == c.alertID, at: testTime}
			}
			return send, nil
		},
		maxAge: 30 * time.Second,
		now:    func() time.Time { return testTime.Add(time.Second) },
		m:      newMetrics(),
	}
}

func critical(seq uint32) *pulsesyncv1.TelemetryFrame {
	f := frame()
	f.Seq = seq
	f.Spo2Percent = proto.Float64(84)
	return f
}

func TestRuleBreachIsExclusive(t *testing.T) {
	for v, want := range map[float64]bool{89.9: true, 90: false, 99: false} {
		if _, got := spo2Critical.breach(v); got != want {
			t.Errorf("SpO2 < 90 breach(%v) = %v, want %v", v, got, want)
		}
	}
	if threshold, ok := hrWarning.breach(121); !ok || threshold != 120 {
		t.Errorf("breach(121) = %v, %v; want the upper bound 120", threshold, ok)
	}
	if threshold, ok := hrWarning.breach(49); !ok || threshold != 50 {
		t.Errorf("breach(49) = %v, %v; want the lower bound 50", threshold, ok)
	}
}

func TestRuleSetMergesPatientOverrides(t *testing.T) {
	stricter := spo2Critical
	stricter.Min = proto.Float64(92)
	tempRule := Rule{Metric: Temperature, Severity: pulsesyncv1.Severity_SEVERITY_WARNING, Max: proto.Float64(37.5)}
	rs := newRuleSet([]Rule{spo2Critical, hrWarning}, nil, nil, map[string][]Rule{"pat-a": {stricter, tempRule}})

	got := rs.forPatient("pat-a")
	if len(got) != 3 {
		t.Fatalf("pat-a has %d rules, want 3 (HR default, overridden SpO2, own temperature)", len(got))
	}
	for _, r := range got {
		if r.Metric == SpO2 && *r.Min != 92 {
			t.Errorf("pat-a's SpO2 rule has min %v, want the override 92", *r.Min)
		}
	}
	if other := rs.forPatient("pat-b"); len(other) != 2 || *other[0].Min != 90 {
		t.Errorf("pat-b's rules = %+v, want the defaults", other)
	}
	if rs.len() != 5 {
		t.Errorf("len() = %d, want 2 defaults + 3 for pat-a", rs.len())
	}
}

func TestRuleIDsDistinguishWindowsAndSeverities(t *testing.T) {
	if got := spo2Critical.id(); got != "spo2:critical:0s" {
		t.Errorf("id() = %q", got)
	}
	if hrWarning.id() == (Rule{Metric: HeartRate, Severity: pulsesyncv1.Severity_SEVERITY_WARNING, Window: time.Minute}).id() {
		t.Error("rules with different windows share an id")
	}
}

func TestAverageNeedsCoverage(t *testing.T) {
	at := testTime
	samples := func(offsets ...time.Duration) []Sample {
		var s []Sample
		for i, o := range offsets {
			s = append(s, Sample{At: at.Add(-o), Value: float64(100 + 10*i)})
		}
		return s
	}
	if _, ok := average(samples(time.Second, 0), at, 30*time.Second); ok {
		t.Error("two readings over 1 s averaged for a 30 s window, want too little coverage")
	}
	if avg, ok := average(samples(25*time.Second, 10*time.Second, 0), at, 30*time.Second); !ok || avg != 110 {
		t.Errorf("average() = %v, %v; want 110 over 25 s of a 30 s window", avg, ok)
	}
	// Readings outside the window (or after the frame) are ignored.
	if avg, ok := average(samples(40*time.Second, 25*time.Second, 0, -time.Second), at, 30*time.Second); !ok || avg != 115 {
		t.Errorf("average() = %v, %v; want 115 from the two readings in the window", avg, ok)
	}
	if _, ok := average(nil, at, 30*time.Second); ok {
		t.Error("an empty window was averaged")
	}
}

func TestEvaluateRaisesOneAlertPerCondition(t *testing.T) {
	e := testRules([]Rule{spo2Critical}, nil)
	// critical(1) twice in the batch, as a redelivery within one poll.
	out, _, err := e.evaluate(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1), frame(), critical(1), critical(2)}, testTime)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 {
		t.Fatalf("%d alerts, want 1 for the ongoing condition", len(out))
	}
	a := out[0].alert
	if out[0].claim.key != "alert:{sim-pat-00001}:spo2:critical:0s" || out[0].claim.alertID != a.GetAlertId() {
		t.Errorf("claim = %+v, want the condition key and the alert's ID", out[0].claim)
	}
	if a.GetPatientId() != "sim-pat-00001" || a.GetMetric() != pulsesyncv1.Metric_METRIC_SPO2 || a.GetValue() != 84 ||
		a.GetThreshold() != 90 || a.GetSeverity() != pulsesyncv1.Severity_SEVERITY_CRITICAL || a.GetWindow() != nil {
		t.Errorf("alert = %v", a)
	}
	h := a.GetHops()
	if !h.GetSentAt().AsTime().Equal(testTime) || !h.GetIngestedAt().AsTime().Equal(testTime.Add(time.Millisecond)) ||
		!h.GetConsumedAt().AsTime().Equal(testTime) || !h.GetDetectedAt().AsTime().Equal(testTime.Add(time.Second)) {
		t.Errorf("hops = %v", h)
	}
	if testutil.ToFloat64(e.m.suppressed) != 1 {
		t.Error("want the second breach counted as suppressed")
	}

	// The triggering frame redelivered: its alert is published again with the
	// same ID; a later breach is still suppressed.
	again, _, err := e.evaluate(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1), critical(3)}, testTime)
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != 1 || again[0].alert.GetAlertId() != a.GetAlertId() {
		t.Errorf("after redelivery got %v, want the same alert again", again)
	}
}

func TestEvaluateSkipsLateFrames(t *testing.T) {
	// Consumed fresh, but evaluated 31 s later (the batch's steps were
	// retrying through an outage): too old to alert on.
	e := testRules([]Rule{spo2Critical}, nil)
	e.now = func() time.Time { return testTime.Add(31 * time.Second) }
	out, _, err := e.evaluate(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1)}, testTime)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 0 || testutil.ToFloat64(e.m.late) != 1 {
		t.Errorf("%d alerts for a frame evaluated 31 s after it arrived, want none and 1 late", len(out))
	}
}

func TestEvaluateCountsLateFramesOnlyOnSuccess(t *testing.T) {
	failing := func(context.Context, []windowQuery) ([][]Sample, error) { return nil, errors.New("redis down") }
	e := testRules([]Rule{hrWarning}, failing)
	old := frame()
	old.IngestedAt = timestamppb.New(testTime.Add(-time.Minute))
	old.SentAt = old.IngestedAt
	if _, _, err := e.evaluate(t.Context(), []*pulsesyncv1.TelemetryFrame{old, frame()}, testTime); err == nil {
		t.Fatal("want the failed read's error")
	}
	if got := testutil.ToFloat64(e.m.late); got != 0 {
		t.Errorf("late = %v after a failed evaluation, want 0 (it's counted when the retry succeeds)", got)
	}
}

func TestEvaluateWindowedRule(t *testing.T) {
	var asked []windowQuery
	high := func(_ context.Context, qs []windowQuery) ([][]Sample, error) {
		asked = qs
		out := make([][]Sample, len(qs))
		for i, q := range qs {
			for s := q.To.Add(-29 * time.Second); !s.After(q.To); s = s.Add(time.Second) {
				out[i] = append(out[i], Sample{At: s, Value: 130})
			}
		}
		return out, nil
	}
	e := testRules([]Rule{hrWarning, spo2Critical}, high)
	out, _, err := e.evaluate(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	at := testTime.Add(time.Millisecond) // the frame's ingested_at
	if len(asked) != 1 || asked[0].Metric != HeartRate || !asked[0].To.Equal(at) || !asked[0].From.Equal(at.Add(-30*time.Second)) {
		t.Errorf("window reads = %+v, want heart rate over the 30 s before arrival", asked)
	}
	if len(out) != 1 || out[0].alert.GetValue() != 130 || out[0].alert.GetThreshold() != 120 || out[0].alert.GetWindow().AsDuration() != 30*time.Second {
		t.Errorf("alerts = %v, want one for the 130 average over 30 s", out)
	}
}

func TestEvaluatePassesErrorsOn(t *testing.T) {
	failing := func(context.Context, []windowQuery) ([][]Sample, error) { return nil, errors.New("redis down") }
	if _, _, err := testRules([]Rule{hrWarning}, failing).evaluate(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime); err == nil {
		t.Error("a failed window read was ignored")
	}
	e := testRules([]Rule{spo2Critical}, nil)
	e.claim = func(context.Context, []claim, claimPolicy) ([]granted, error) {
		return nil, errors.New("redis down")
	}
	if _, _, err := e.evaluate(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1)}, testTime); err == nil {
		t.Error("a failed claim was ignored")
	}
}

func TestAlertIDsAreStable(t *testing.T) {
	ids := alertIDs{key: []byte("k1")}
	a := breach{frame: critical(1), rule: spo2Critical, value: 84}
	b := a
	b.value = 85 // the ID doesn't depend on the computed value
	if ids.of(a) != ids.of(b) {
		t.Error("the same frame and rule gave different alert IDs")
	}
	c := breach{frame: critical(2), rule: spo2Critical}
	d := breach{frame: critical(1), rule: hrWarning}
	if ids.of(a) == ids.of(c) || ids.of(a) == ids.of(d) {
		t.Error("different frames or rules share an alert ID")
	}
	f := critical(1)
	f.SentAt = timestamppb.New(testTime.Add(time.Hour)) // seq reused after a simulator restart
	if ids.of(a) == ids.of(breach{frame: f, rule: spo2Critical}) {
		t.Error("a reused seq with a new sent_at shares an alert ID")
	}
	if ids.of(a) == (alertIDs{key: []byte("k2")}).of(a) {
		t.Error("the alert ID doesn't depend on the key; it could be brute-forced back to the IDs")
	}
	shared := newAlertIDs([]byte("shared"))
	if string(shared.key) != string(newAlertIDs([]byte("shared")).key) || string(shared.key) == "shared" {
		t.Error("newAlertIDs should derive the same key from the shared one, without using it as is")
	}
	if r1, r2 := newAlertIDs(nil), newAlertIDs(nil); string(r1.key) == string(r2.key) {
		t.Error("newAlertIDs should use a random key without a shared one")
	}
}

// TestRuleSetMergesWardDefaults checks the levels of rules (#46): a ward's
// rule replaces the global default for patients on that ward only, and a
// patient's override replaces either.
func TestRuleSetMergesWardDefaults(t *testing.T) {
	f := proto.Float64
	wardSpO2 := spo2Critical
	wardSpO2.Min = f(92)
	wardTemp := Rule{Metric: Temperature, Severity: pulsesyncv1.Severity_SEVERITY_WARNING, Max: f(37.8)}
	ownSpO2 := spo2Critical
	ownSpO2.Min = f(88)
	rs := newRuleSet(
		[]Rule{spo2Critical, hrWarning},
		map[string][]Rule{"icu": {wardSpO2, wardTemp}},
		map[string]string{"pat-icu": "icu", "pat-icu-own": "icu", "pat-gen": "general"},
		map[string][]Rule{"pat-icu-own": {ownSpO2}, "pat-gen-own": {ownSpO2}},
	)
	criticalMin := func(rules []Rule, m Metric) *float64 {
		for _, r := range rules {
			if r.Metric == m && r.Severity == pulsesyncv1.Severity_SEVERITY_CRITICAL {
				return r.Min
			}
		}
		return nil
	}
	for patient, want := range map[string]struct {
		spo2  float64
		rules int
	}{
		"pat-icu":     {92, 3}, // the ward's SpO2 and temperature, the default heart rate
		"pat-icu-own": {88, 3}, // their own SpO2 over the ward's
		"pat-gen":     {90, 2}, // a ward without rules: the defaults
		"pat-gen-own": {88, 2}, // no ward known: their own over the defaults
		"pat-other":   {90, 2}, // nobody special: the defaults
	} {
		got := rs.forPatient(patient)
		if m := criticalMin(got, SpO2); len(got) != want.rules || m == nil || *m != want.spo2 {
			t.Errorf("%s: %d rules, SpO2 min %v; want %d rules, SpO2 min %v", patient, len(got), m, want.rules, want.spo2)
		}
	}
	if got := rs.forPatient("pat-icu"); !slices.ContainsFunc(got, func(r Rule) bool { return r.Metric == Temperature }) {
		t.Error("pat-icu should have the ward's temperature rule, which replaces no default")
	}
}

func TestBuildRules(t *testing.T) {
	f := proto.Float64
	pat := "pat-a"
	defaults := []thresholdRow{
		{Metric: "SPO2", Severity: "CRITICAL", Min: f(90)},
		{Metric: "HEART_RATE", Severity: "CRITICAL", Min: f(40), Max: f(150)},
		{Metric: "TEMPERATURE", Severity: "CRITICAL", Min: f(35), Max: f(39.5)},
	}
	rows := append(slices.Clone(defaults),
		thresholdRow{Metric: "TEMPERATURE", Severity: "WARNING", Min: f(36), WindowSeconds: 120}, // longer than the window
		thresholdRow{Metric: "BLOOD_SUGAR", Severity: "CRITICAL", Min: f(4)},                     // unknown metric
		thresholdRow{Metric: "SPO2", Severity: "SEVERE", Min: f(80)},                             // unknown severity
		thresholdRow{PatientID: &pat, Metric: "SPO2", Severity: "CRITICAL", Min: f(92)},
		thresholdRow{PatientID: &pat, Metric: "HEART_RATE", Severity: "CRITICAL", Max: f(130), WindowSeconds: 120}, // skipped: the default applies
	)
	rs, err := buildRules(rows, nil, time.Minute, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.defaults) != 3 {
		t.Errorf("%d defaults, want the 3 valid ones", len(rs.defaults))
	}
	got := rs.forPatient(pat)
	if len(got) != 3 {
		t.Fatalf("pat-a has %d rules, want 3", len(got))
	}
	for _, r := range got {
		if r.Metric == SpO2 && *r.Min != 92 {
			t.Errorf("pat-a's SpO2 min = %v, want the override 92", *r.Min)
		}
		if r.Metric == HeartRate && (r.Max == nil || *r.Max != 150) {
			t.Error("pat-a's skipped heart-rate override should leave the default in force")
		}
	}
	// Ward rows are a ward's, not global defaults: they can't stand in for a
	// missing default, and a skipped one leaves the default in force.
	ward, wardPat := "icu", "pat-icu"
	wardRows := append(slices.Clone(defaults),
		thresholdRow{Ward: &ward, Metric: "SPO2", Severity: "CRITICAL", Min: f(93)},
		thresholdRow{Ward: &ward, Metric: "HEART_RATE", Severity: "CRITICAL", Max: f(120), WindowSeconds: 120}, // skipped: too long
	)
	rs, err = buildRules(wardRows, map[string]string{wardPat: ward}, time.Minute, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	if len(rs.defaults) != 3 {
		t.Errorf("%d defaults with ward rows loaded, want the 3 global ones", len(rs.defaults))
	}
	wardRules := rs.forPatient(wardPat)
	if len(wardRules) != 3 {
		t.Fatalf("%s has %d rules, want the 3 CRITICAL ones", wardPat, len(wardRules))
	}
	for _, r := range wardRules {
		if r.Metric == SpO2 && *r.Min != 93 {
			t.Errorf("%s's SpO2 min = %v, want the ward's 93", wardPat, *r.Min)
		}
		if r.Metric == HeartRate && (r.Max == nil || *r.Max != 150) {
			t.Errorf("%s's skipped ward heart-rate rule should leave the default in force", wardPat)
		}
	}
	icuOnly := []thresholdRow{defaults[0], defaults[1], {Ward: &ward, Metric: "TEMPERATURE", Severity: "CRITICAL", Min: f(35)}}
	if _, err := buildRules(icuOnly, nil, time.Minute, slog.New(slog.DiscardHandler)); err == nil {
		t.Error("a ward's CRITICAL temperature rule was accepted in place of the global default")
	}
	if _, err := buildRules(defaults[:2], nil, time.Minute, slog.New(slog.DiscardHandler)); err == nil {
		t.Error("rules without a default CRITICAL temperature rule were accepted")
	}
	if _, err := buildRules(nil, nil, time.Minute, slog.New(slog.DiscardHandler)); err == nil {
		t.Error("an empty thresholds table was accepted")
	}
}

func TestProcessPublishesAlertsAfterWriting(t *testing.T) {
	var steps []string
	published := 0
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		steps = append(steps, "write")
		return []bool{true}, 0, nil
	})
	// A windowed rule as well, so evaluating reads the windows.
	c.rules = testRules([]Rule{spo2Critical, hrWarning}, func(context.Context, []windowQuery) ([][]Sample, error) {
		steps = append(steps, "evaluate")
		return [][]Sample{nil, nil}, nil
	})
	c.publish = func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
		steps = append(steps, "publish")
		done := make(chan error, 1)
		if published++; published < 2 {
			done <- errors.New("kafka down")
		} else {
			done <- nil
		}
		return done
	}
	var marked []claim
	c.markSent = func(_ context.Context, claims []claim) error {
		steps = append(steps, "mark sent")
		marked = claims
		return nil
	}
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1)}, testTime) {
		t.Fatal("process() = false")
	}
	if want := "write,evaluate,publish,publish,mark sent"; strings.Join(steps, ",") != want {
		t.Errorf("steps = %v, want %s (publish retried once)", steps, want)
	}
	if len(marked) != 1 {
		t.Errorf("marked %d claims sent, want the published alert's", len(marked))
	}
	if testutil.ToFloat64(c.m.alerts.WithLabelValues("spo2", "critical")) != 1 || testutil.ToFloat64(c.m.produceErrors) != 1 {
		t.Error("want 1 alert and 1 retried publish counted")
	}
	// Consumed at testTime, detected a second later (#11's consumed_at to
	// detected_at hop).
	var pb dto.Metric
	if err := c.m.detectDelay.Write(&pb); err != nil {
		t.Fatal(err)
	}
	if n, sum := pb.GetHistogram().GetSampleCount(), pb.GetHistogram().GetSampleSum(); n != 1 || sum != 1 {
		t.Errorf("detect delay = %d observations summing to %v s, want one of 1 s", n, sum)
	}
}

func TestProcessKeepsOneProduceInFlight(t *testing.T) {
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		return []bool{true}, 0, nil
	})
	c.stepTimeout = 50 * time.Millisecond
	c.rules = testRules([]Rule{spo2Critical}, nil)
	c.markSent = func(context.Context, []claim) error { return nil }
	// Kafka answers only after several attempts have timed out.
	produced := 0
	c.publish = publishTo(nil, func(context.Context, ...*kgo.Record) kgo.ProduceResults {
		produced++
		time.Sleep(300 * time.Millisecond)
		return kgo.ProduceResults{{}}
	})
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1)}, testTime) {
		t.Fatal("process() = false")
	}
	if produced != 1 || testutil.ToFloat64(c.m.produceErrors) < 2 {
		t.Errorf("produced %d times over %v timed-out attempts, want once", produced, testutil.ToFloat64(c.m.produceErrors))
	}
}

func TestThresholdsReloadOnRequestOneAtATime(t *testing.T) {
	var loads, inFlight atomic.Int32
	release := make(chan struct{})
	load := func(context.Context) (*ruleSet, error) {
		if inFlight.Add(1) > 1 {
			t.Error("two reloads at once")
		}
		defer inFlight.Add(-1)
		if loads.Add(1) > 1 {
			<-release
		}
		return &ruleSet{}, nil
	}
	th, err := newThresholds(t.Context(), load, func(context.Context) (*ruleSet, time.Time, time.Duration, error) {
		return nil, time.Time{}, 0, errors.New("no cached copy")
	}, newMetrics(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	go th.run(t.Context(), time.Hour)
	th.reload()
	waitFor(t, func() bool { return loads.Load() == 2 })
	// A burst during a reload makes one more reload, not one each.
	for range 5 {
		th.reload()
	}
	close(release)
	waitFor(t, func() bool { return loads.Load() == 3 })
	time.Sleep(50 * time.Millisecond)
	if n := loads.Load(); n != 3 {
		t.Errorf("%d loads, want 3 (startup, the request, and one for the burst)", n)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
