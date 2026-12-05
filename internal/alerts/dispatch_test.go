package alerts

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/logging"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/recipients"
)

type fakeDedupe struct {
	mu   sync.Mutex
	done map[string]bool
	fail int // calls to fail before succeeding
}

func (f *fakeDedupe) dispatched(_ context.Context, id string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail > 0 {
		f.fail--
		return false, errors.New("redis down")
	}
	return f.done[id], nil
}

func (f *fakeDedupe) markDispatched(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.done[id] = true
	return nil
}

type fakeRecipients struct {
	mu      sync.Mutex
	to      []recipients.Recipient
	removed []string
	gone    int64 // how many of the tokens Remove is given are already gone
}

func (f *fakeRecipients) ForPatient(context.Context, string) ([]recipients.Recipient, error) {
	return f.to, nil
}

func (f *fakeRecipients) Remove(_ context.Context, tokens ...string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, tokens...)
	return int64(len(tokens)) - f.gone, nil
}

type fakeHops struct {
	mu       sync.Mutex
	recorded []*pulsesyncv1.Alert
	pushed   []string
	calls    int   // record calls
	err      error // what every call returns, if set
}

func (f *fakeHops) record(_ context.Context, a *pulsesyncv1.Alert) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return f.err
	}
	f.recorded = append(f.recorded, a)
	return nil
}

func (f *fakeHops) markPushed(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.pushed = append(f.pushed, id)
	return nil
}

// fakeSender answers each token with its scripted errors in turn, then nil.
type fakeSender struct {
	mu     sync.Mutex
	script map[string][]error
	sent   map[string][]message
}

func (f *fakeSender) send(_ context.Context, to recipients.Recipient, msg message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if errs := f.script[to.Token]; len(errs) > 0 {
		f.script[to.Token] = errs[1:]
		return errs[0]
	}
	f.sent[to.Token] = append(f.sent[to.Token], msg)
	return nil
}

func newTestDispatcher(to []recipients.Recipient, script map[string][]error) (*dispatcher, *fakeDedupe, *fakeRecipients, *fakeSender) {
	dd := &fakeDedupe{done: map[string]bool{}}
	rs := &fakeRecipients{to: to}
	s := &fakeSender{script: script, sent: map[string][]message{}}
	if s.script == nil {
		s.script = map[string][]error{}
	}
	d := &dispatcher{
		dedupe: dd, recipients: rs, hops: &fakeHops{}, sender: s, fcmDown: &atomic.Bool{}, pushDeadline: pushDeadline, maxAge: 6 * time.Minute,
		now: func() time.Time { return t0.Add(time.Second) }, m: newMetrics(), log: slog.New(slog.DiscardHandler),
	}
	return d, dd, rs, s
}

func TestDispatchPushesOnceAndStampsDispatchedAt(t *testing.T) {
	to := []recipients.Recipient{{Token: "a", Platform: "ANDROID"}, {Token: "b", Platform: "WEB"}}
	d, dd, _, s := newTestDispatcher(to, nil)
	a := testAlert("alert-1", pulsesyncv1.Severity_SEVERITY_CRITICAL)
	a.Hops.DispatchedAt = nil
	if !d.dispatch(t.Context(), a) {
		t.Fatal("dispatch returned false")
	}
	for _, r := range to {
		if len(s.sent[r.Token]) != 1 {
			t.Fatalf("token %s got %d pushes, want 1", r.Token, len(s.sent[r.Token]))
		}
		_, got := decodePush(t, s.sent[r.Token][0].body(r))
		if !got.GetHops().GetDispatchedAt().AsTime().Equal(t0.Add(time.Second)) {
			t.Errorf("token %s's push has dispatched_at %v, want %v", r.Token, got.GetHops().GetDispatchedAt().AsTime(), t0.Add(time.Second))
		}
	}
	if a.GetHops().GetDispatchedAt() != nil {
		t.Error("dispatch changed the consumed alert instead of a copy")
	}
	if !dd.done["alert-1"] {
		t.Error("the alert wasn't marked dispatched")
	}
	// Delivered again (a redelivery or a republish): not pushed again.
	if !d.dispatch(t.Context(), a) || len(s.sent["a"]) != 1 {
		t.Errorf("a duplicate was pushed again: %v", s.sent["a"])
	}
}

func TestDispatchRetriesAndRemovesTokens(t *testing.T) {
	to := []recipients.Recipient{{Token: "flaky"}, {Token: "gone"}, {Token: "bad-payload"}, {Token: "bad-token"}}
	d, dd, rs, s := newTestDispatcher(to, map[string][]error{
		"flaky":       {&sendError{status: 503, code: "UNAVAILABLE", retryable: true}, errors.New("connection reset")},
		"gone":        {&sendError{status: 404, code: "UNREGISTERED", removeToken: true}},
		"bad-payload": {&sendError{status: 400, code: "INVALID_ARGUMENT"}},
		"bad-token":   {&sendError{status: 400, code: "INVALID_ARGUMENT", removeToken: true}},
	})
	dd.fail = 2 // Redis fails twice first
	if !d.dispatch(t.Context(), testAlert("alert-2", pulsesyncv1.Severity_SEVERITY_WARNING)) {
		t.Fatal("dispatch returned false")
	}
	if len(s.sent["flaky"]) != 1 {
		t.Errorf("the flaky token got %d pushes, want 1 after two retries", len(s.sent["flaky"]))
	}
	slices.Sort(rs.removed)
	if !slices.Equal(rs.removed, []string{"bad-token", "gone"}) {
		t.Errorf("removed %v, want the unregistered and invalid tokens only", rs.removed)
	}
	if !dd.done["alert-2"] {
		t.Error("the alert wasn't marked dispatched after a refused push")
	}
}

// TestDispatchLogsRemovedRegistrations checks the count of removed tokens
// reaches the log through the redacting logger, which hides any key with
// "token" in it (#60).
func TestDispatchLogsRemovedRegistrations(t *testing.T) {
	to := []recipients.Recipient{{Token: "kept-phone"}, {Token: "gone-phone"}, {Token: "refused-phone"}}
	d, _, rs, _ := newTestDispatcher(to, map[string][]error{
		"gone-phone":    {&sendError{status: 404, code: "UNREGISTERED", removeToken: true}},
		"refused-phone": {&sendError{status: 400, code: "INVALID_ARGUMENT", removeToken: true}},
	})
	// One of the two refused tokens was already deleted (say, by a sign-out
	// during the push), so only one row goes: the log counts that, as the
	// metric does, not the tokens FCM refused.
	rs.gone = 1
	var buf bytes.Buffer
	d.log = logging.New(&buf, "alerts", slog.LevelInfo, []byte("0123456789abcdef0123456789abcdef"))
	if !d.dispatch(t.Context(), testAlert("alert-log", pulsesyncv1.Severity_SEVERITY_CRITICAL)) {
		t.Fatal("dispatch returned false")
	}
	var dispatched map[string]any
	for line := range strings.Lines(buf.String()) {
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("invalid JSON log line %q: %v", line, err)
		}
		if rec["msg"] == "alert dispatched" {
			dispatched = rec
		}
	}
	if dispatched == nil {
		t.Fatalf("no \"alert dispatched\" line in %s", buf.String())
	}
	if got := dispatched["registrations_removed"]; got != float64(1) {
		t.Errorf("registrations_removed = %v, want 1 in %v", got, dispatched)
	}
	if got := testutil.ToFloat64(d.m.tokensRemoved); got != 1 {
		t.Errorf("alerts_tokens_removed_total = %v, want 1 like the log", got)
	}
	if got := dispatched["recipients"]; got != float64(3) {
		t.Errorf("recipients = %v, want 3", got)
	}
	for _, r := range to {
		if strings.Contains(buf.String(), r.Token) {
			t.Errorf("token %s reached the log: %s", r.Token, buf.String())
		}
	}
}

// TestDispatchRecordsHopsBeforePushing checks each alert's hops are stored
// (#11) before any push, so a phone's receipt never arrives before its
// alert's row.
func TestDispatchRecordsHopsBeforePushing(t *testing.T) {
	to := []recipients.Recipient{{Token: "a"}}
	d, _, _, s := newTestDispatcher(to, nil)
	hops := &fakeHops{}
	ordered := &orderedHops{fakeHops: hops, pushed: func() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.sent["a"]) }}
	d.hops = ordered
	if !d.dispatch(t.Context(), testAlert("alert-hops", pulsesyncv1.Severity_SEVERITY_CRITICAL)) {
		t.Fatal("dispatch returned false")
	}
	if len(hops.recorded) != 1 {
		t.Fatalf("hops recorded %d times, want once", len(hops.recorded))
	}
	if got := hops.recorded[0].GetHops().GetDispatchedAt().AsTime(); !got.Equal(t0.Add(time.Second)) {
		t.Errorf("recorded dispatched_at = %v, want %v", got, t0.Add(time.Second))
	}
	if ordered.pushedFirst != 0 {
		t.Errorf("%d pushes went out before the hops were recorded", ordered.pushedFirst)
	}
	if len(s.sent["a"]) != 1 {
		t.Errorf("got %d pushes, want 1", len(s.sent["a"]))
	}
	if !slices.Equal(hops.pushed, []string{"alert-hops"}) {
		t.Errorf("marked pushed %v, want the alert once its pushes went out", hops.pushed)
	}
}

// TestDispatchPushesWhenHopsFail checks a failure to store the hops (the
// table missing, the database refusing) is tried once and doesn't hold up
// the alert: it's pushed and marked, and the failure counted.
func TestDispatchPushesWhenHopsFail(t *testing.T) {
	d, dd, _, s := newTestDispatcher([]recipients.Recipient{{Token: "a"}}, nil)
	hops := &fakeHops{err: errors.New("relation \"alert_hops\" does not exist")}
	d.hops = hops
	if !d.dispatch(t.Context(), testAlert("alert-no-hops", pulsesyncv1.Severity_SEVERITY_CRITICAL)) {
		t.Fatal("dispatch returned false")
	}
	if len(s.sent["a"]) != 1 || !dd.done["alert-no-hops"] {
		t.Errorf("got %d pushes, marked %v; want the alert pushed once and marked", len(s.sent["a"]), dd.done["alert-no-hops"])
	}
	if hops.calls != 1 {
		t.Errorf("the hops were tried %d times, want once", hops.calls)
	}
	if n := testutil.ToFloat64(d.m.hopsUnrecorded); n != 1 {
		t.Errorf("alerts_hops_unrecorded_total = %v, want 1", n)
	}
}

// orderedHops notes how many pushes had gone out when the hops were
// recorded.
type orderedHops struct {
	*fakeHops
	pushed      func() int
	pushedFirst int
}

func (o *orderedHops) record(ctx context.Context, a *pulsesyncv1.Alert) error {
	o.pushedFirst = o.pushed()
	return o.fakeHops.record(ctx, a)
}

func TestDispatchStopsAtShutdownWithoutMarking(t *testing.T) {
	d, dd, _, _ := newTestDispatcher([]recipients.Recipient{{Token: "down"}}, map[string][]error{
		"down": {&sendError{retryable: true, code: "UNAVAILABLE"}, &sendError{retryable: true, code: "UNAVAILABLE"}, &sendError{retryable: true, code: "UNAVAILABLE"}},
	})
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	if d.dispatch(ctx, testAlert("alert-3", pulsesyncv1.Severity_SEVERITY_CRITICAL)) {
		t.Error("dispatch returned true while FCM was down and the service stopping")
	}
	if dd.done["alert-3"] {
		t.Error("an undelivered alert was marked dispatched; it wouldn't be delivered again")
	}
}

// TestDispatchDropsExpiredAlerts checks an alert detected more than maxAge
// ago is dropped, not pushed or marked, as a new group's first start or a
// backlog after an outage delivers (#119), while one detected at maxAge is
// still pushed.
func TestDispatchDropsExpiredAlerts(t *testing.T) {
	to := []recipients.Recipient{{Token: "a", Platform: "ANDROID"}}
	for name, tc := range map[string]struct {
		detected *timestamppb.Timestamp
		pushed   bool
	}{
		"past the max age": {timestamppb.New(t0.Add(time.Second - 6*time.Minute - time.Millisecond)), false},
		"at the max age":   {timestamppb.New(t0.Add(time.Second - 6*time.Minute)), true},
	} {
		t.Run(name, func(t *testing.T) {
			d, dd, _, s := newTestDispatcher(to, nil)
			hops := &fakeHops{}
			d.hops = hops
			a := testAlert("alert-1", pulsesyncv1.Severity_SEVERITY_CRITICAL)
			a.Hops.DetectedAt = tc.detected
			if !d.dispatch(t.Context(), a) {
				t.Fatal("dispatch returned false")
			}
			if pushed := len(s.sent["a"]) == 1; pushed != tc.pushed {
				t.Fatalf("%d pushes, want pushed %v", len(s.sent["a"]), tc.pushed)
			}
			expired := 0.0
			if !tc.pushed {
				expired = 1
			}
			if got := testutil.ToFloat64(d.m.expired); got != expired {
				t.Errorf("alerts_expired_total = %v, want %v", got, expired)
			}
			if dd.done["alert-1"] != tc.pushed || (hops.calls > 0) != tc.pushed {
				t.Errorf("marked dispatched %v, hops recorded %d times; want both only if pushed", dd.done["alert-1"], hops.calls)
			}
		})
	}
}

func TestDispatchWithNoRecipients(t *testing.T) {
	d, dd, _, _ := newTestDispatcher(nil, nil)
	if !d.dispatch(t.Context(), testAlert("alert-4", pulsesyncv1.Severity_SEVERITY_CRITICAL)) || !dd.done["alert-4"] {
		t.Error("an alert with no recipients should be dispatched (to nobody) and marked")
	}
}

// TestDispatchGivesUpAtTheDeadline checks a recipient FCM keeps failing for
// can't hold the alert, and the alerts after it, past the push deadline.
func TestDispatchGivesUpAtTheDeadline(t *testing.T) {
	down := make([]error, 100)
	for i := range down {
		down[i] = &sendError{retryable: true, code: "UNAVAILABLE"}
	}
	d, dd, _, s := newTestDispatcher([]recipients.Recipient{{Token: "down"}, {Token: "fine"}}, map[string][]error{"down": down})
	d.pushDeadline = 300 * time.Millisecond
	start := time.Now()
	if !d.dispatch(t.Context(), testAlert("alert-5", pulsesyncv1.Severity_SEVERITY_CRITICAL)) {
		t.Fatal("dispatch returned false")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("dispatch took %v, want about the 300 ms deadline", took)
	}
	if !dd.done["alert-5"] || len(s.sent["fine"]) != 1 {
		t.Errorf("after the deadline: marked %v, other recipient got %d pushes; want marked, 1", dd.done["alert-5"], len(s.sent["fine"]))
	}
	if got := testutil.ToFloat64(d.m.pushes.WithLabelValues("timed_out")); got != 1 {
		t.Errorf("timed_out pushes = %v, want 1", got)
	}
}

// TestServiceLevelErrorsMarkFCMDown checks failures that would fail every
// push make the service unhealthy, until FCM accepts a push again.
func TestServiceLevelErrorsMarkFCMDown(t *testing.T) {
	refused := make([]error, 100)
	for i := range refused {
		refused[i] = &sendError{status: 403, code: "PERMISSION_DENIED", retryable: true, serviceLevel: true}
	}
	d, _, _, s := newTestDispatcher([]recipients.Recipient{{Token: "a"}}, map[string][]error{"a": refused})
	d.pushDeadline = 400 * time.Millisecond
	d.dispatch(t.Context(), testAlert("alert-6", pulsesyncv1.Severity_SEVERITY_CRITICAL))
	if !d.fcmDown.Load() || testutil.ToFloat64(d.m.pushes.WithLabelValues("service_error")) != 1 {
		t.Errorf("after service-level failures: down %v, service_error %v; want true, 1", d.fcmDown.Load(), testutil.ToFloat64(d.m.pushes.WithLabelValues("service_error")))
	}
	s.mu.Lock()
	s.script["a"] = nil // FCM accepts pushes again
	s.mu.Unlock()
	d.pushDeadline = pushDeadline
	d.dispatch(t.Context(), testAlert("alert-7", pulsesyncv1.Severity_SEVERITY_CRITICAL))
	if d.fcmDown.Load() {
		t.Error("still down after FCM accepted a push")
	}
}

func TestValidAlerts(t *testing.T) {
	ok := testAlert("0123456789abcdef0123456789abcdef", pulsesyncv1.Severity_SEVERITY_CRITICAL)
	if !valid(ok) {
		t.Fatal("a well-formed alert was refused")
	}
	for name, mutate := range map[string]func(a *pulsesyncv1.Alert){
		"short ID":         func(a *pulsesyncv1.Alert) { a.AlertId = "abc" },
		"upper-case ID":    func(a *pulsesyncv1.Alert) { a.AlertId = "0123456789ABCDEF0123456789ABCDEF" },
		"no patient":       func(a *pulsesyncv1.Alert) { a.PatientId = "" },
		"unknown severity": func(a *pulsesyncv1.Alert) { a.Severity = 12345 },
		"no severity":      func(a *pulsesyncv1.Alert) { a.Severity = pulsesyncv1.Severity_SEVERITY_UNSPECIFIED },
		"no detected_at":   func(a *pulsesyncv1.Alert) { a.Hops.DetectedAt = nil },
		"no hops":          func(a *pulsesyncv1.Alert) { a.Hops = nil },
	} {
		a := proto.CloneOf(ok)
		mutate(a)
		if valid(a) {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestPlatformAuthFailuresAreCountedApart(t *testing.T) {
	d, _, rs, _ := newTestDispatcher([]recipients.Recipient{{Token: "ios", Platform: "IOS"}}, map[string][]error{
		"ios": {classify(401, "", []byte(`{"error": {"status": "UNAUTHENTICATED", "details": [{"errorCode": "THIRD_PARTY_AUTH_ERROR"}]}}`))},
	})
	if !d.dispatch(t.Context(), testAlert("alert-8", pulsesyncv1.Severity_SEVERITY_CRITICAL)) {
		t.Fatal("dispatch returned false")
	}
	if got := testutil.ToFloat64(d.m.pushes.WithLabelValues("platform_auth")); got != 1 || len(rs.removed) != 0 || d.fcmDown.Load() {
		t.Errorf("platform_auth = %v, removed %v, down %v; want 1, none, false", got, rs.removed, d.fcmDown.Load())
	}
}

func TestRewindTo(t *testing.T) {
	rec := func(topic string, partition int32, offset int64) *kgo.Record {
		return &kgo.Record{Topic: topic, Partition: partition, Offset: offset, LeaderEpoch: 3}
	}
	// Partitions interleaved, each in offset order, one starting mid-batch.
	got := rewindTo([]*kgo.Record{rec("t", 0, 7), rec("t", 1, 40), rec("t", 0, 8), rec("u", 2, 5), rec("t", 1, 41)})
	want := map[string]map[int32]kgo.EpochOffset{
		"t": {0: {Epoch: 3, Offset: 7}, 1: {Epoch: 3, Offset: 40}},
		"u": {2: {Epoch: 3, Offset: 5}},
	}
	if len(got) != len(want) {
		t.Fatalf("rewindTo = %v, want %v", got, want)
	}
	for topic, ps := range want {
		for p, o := range ps {
			if got[topic][p] != o {
				t.Errorf("%s/%d: %v, want %v", topic, p, got[topic][p], o)
			}
		}
		if len(got[topic]) != len(ps) {
			t.Errorf("%s: %v, want %v", topic, got[topic], ps)
		}
	}
}

func TestHandlePushesOnlySignedAlerts(t *testing.T) {
	to := []recipients.Recipient{{Token: "a", Platform: "ANDROID"}}
	d, _, _, s := newTestDispatcher(to, nil)
	key := alertsig.NewKey(config.Secret(strings.Repeat("k", 32)))
	var records []*kgo.Record
	for _, sign := range []func(*pulsesyncv1.Alert){
		func(*pulsesyncv1.Alert) {},
		alertsig.NewKey(config.Secret(strings.Repeat("o", 32))).Sign,
		func(a *pulsesyncv1.Alert) { key.Sign(a); a.Severity = pulsesyncv1.Severity_SEVERITY_WARNING },
		key.Sign,
	} {
		a := testAlert(fmt.Sprintf("%032x", len(records)+1), pulsesyncv1.Severity_SEVERITY_CRITICAL)
		sign(a)
		b, err := proto.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, &kgo.Record{Value: b})
	}
	c := &consumer{key: key, batchBudget: time.Hour, d: d, m: d.m, log: d.log}
	if n, ok := c.handle(t.Context(), records); !ok || n != len(records) {
		t.Fatalf("handled %d, %v; want %d, true", n, ok, len(records))
	}
	if len(s.sent["a"]) != 1 || testutil.ToFloat64(d.m.badSignature) != 3 || testutil.ToFloat64(d.m.invalid) != 0 {
		t.Errorf("%d pushes, %v bad signatures, %v invalid; want only the signed alert pushed and the other 3 counted",
			len(s.sent["a"]), testutil.ToFloat64(d.m.badSignature), testutil.ToFloat64(d.m.invalid))
	}
}

// TestHandleStopsAtTheBudget checks a batch past its budget hands back
// after the alert in hand (always at least one, so the consumer moves on).
func TestHandleStopsAtTheBudget(t *testing.T) {
	d, _, _, _ := newTestDispatcher(nil, nil)
	records := make([]*kgo.Record, 3)
	for i := range records {
		b, err := proto.Marshal(testAlert(fmt.Sprintf("%032x", i+1), pulsesyncv1.Severity_SEVERITY_CRITICAL))
		if err != nil {
			t.Fatal(err)
		}
		records[i] = &kgo.Record{Value: b}
	}
	c := &consumer{d: d, m: d.m, log: d.log}
	for budget, want := range map[time.Duration]int{0: 1, time.Hour: 3} {
		c.batchBudget = budget
		if n, ok := c.handle(t.Context(), records); !ok || n != want {
			t.Errorf("budget %v: handled %d, %v; want %d, true", budget, n, ok, want)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if n, ok := c.handle(ctx, records); ok || n != 0 {
		t.Errorf("at shutdown: handled %d, %v; want 0, false", n, ok)
	}
}
