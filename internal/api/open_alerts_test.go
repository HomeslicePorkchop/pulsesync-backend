package api

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

func spo2Alert(id, patient string) *pulsesyncv1.Alert {
	return &pulsesyncv1.Alert{AlertId: id, PatientId: patient, Metric: pulsesyncv1.Metric_METRIC_SPO2, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL}
}

func hrAlert(id, patient string) *pulsesyncv1.Alert {
	return &pulsesyncv1.Alert{
		AlertId: id, PatientId: patient, Metric: pulsesyncv1.Metric_METRIC_HEART_RATE,
		Severity: pulsesyncv1.Severity_SEVERITY_WARNING, Window: durationpb.New(30 * time.Second),
	}
}

func clearOf(a *pulsesyncv1.Alert) *pulsesyncv1.AlertCleared {
	return &pulsesyncv1.AlertCleared{AlertId: a.GetAlertId(), PatientId: a.GetPatientId(), Metric: a.GetMetric(), Severity: a.GetSeverity(), Window: a.GetWindow()}
}

func detectedAt(a *pulsesyncv1.Alert, at time.Time) *pulsesyncv1.Alert {
	a.Hops = &pulsesyncv1.HopTimestamps{DetectedAt: timestamppb.New(at)}
	return a
}

func clearedAt(c *pulsesyncv1.AlertCleared, at time.Time) *pulsesyncv1.AlertCleared {
	c.ClearedAt = timestamppb.New(at)
	return c
}

func record(t *testing.T, topic string, m proto.Message, offset int64, at time.Time) *kgo.Record {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: topic, Value: b, Offset: offset, Timestamp: at}
}

// listed lists offsets of partitions of topic.
func listed(topic string, offsets map[int32]int64) kadm.ListedOffsets {
	l := kadm.ListedOffsets{topic: {}}
	for p, o := range offsets {
		l[topic][p] = kadm.ListedOffset{Topic: topic, Partition: p, Offset: o}
	}
	return l
}

// drain returns the events queued to c, each as "kind:id".
func drain(t *testing.T, c *liveConn) []string {
	t.Helper()
	var out []string
	for len(c.out) > 0 {
		var ev pulsesyncv1.LiveEvent
		if err := protojson.Unmarshal(<-c.out, &ev); err != nil {
			t.Fatal(err)
		}
		switch e := ev.GetEvent().(type) {
		case *pulsesyncv1.LiveEvent_Alert:
			out = append(out, "alert:"+e.Alert.GetAlertId())
		case *pulsesyncv1.LiveEvent_AlertCleared:
			out = append(out, "cleared:"+e.AlertCleared.GetAlertId())
		case *pulsesyncv1.LiveEvent_Subscribed:
			s := "subscribed"
			for _, a := range e.Subscribed.GetOpenAlerts() {
				s += ":" + a.GetAlertId()
			}
			out = append(out, s)
		default:
			out = append(out, "other")
		}
	}
	return out
}

func TestFeedTracksOpenConditions(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	h.add(c, "uid-1")
	start := time.Now()
	f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
	f.now = func() time.Time { return start }
	// Records before offset 10 were published before the API started.
	ends := listed(alertsTopic, map[int32]int64{0: 10})
	maps.Copy(ends, listed(clearsTopic, map[int32]int64{0: 10}))
	f.replay = newReplay(kadm.ListedOffsets{}, ends)
	before := start.Add(-time.Minute)

	// From before the API started: recorded, not sent. y1's clear is read
	// before y1 itself, as Kafka may hand them over, and still closes it.
	f.handle(record(t, alertsTopic, spo2Alert("a1", "pat-1"), 1, before))
	f.handle(record(t, alertsTopic, hrAlert("h1", "pat-1"), 2, before))
	f.handle(record(t, alertsTopic, spo2Alert("x1", "pat-3"), 3, before))
	f.handle(record(t, clearsTopic, clearOf(spo2Alert("x1", "pat-3")), 1, before))
	f.handle(record(t, clearsTopic, clearOf(hrAlert("y1", "pat-3")), 2, before))
	f.handle(record(t, alertsTopic, hrAlert("y1", "pat-3"), 4, before))
	if err := h.acknowledge(c, &pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1", "pat-3"}}, true); err != nil {
		t.Fatal(err)
	}
	// Open conditions sorted by metric: heart rate, then SpO2.
	if got := drain(t, c); !slices.Equal(got, []string{"subscribed:h1:a1"}) {
		t.Fatalf("after subscribe got %v, want the ack with h1 and a1 open (x1 and y1 cleared)", got)
	}

	// Live: a renotify replaces a1; a1's late clear is sent but leaves the
	// condition open, and the newer alert's closes it. z1, h1's renotify,
	// comes after its own clear, so it's followed by the clear again, and
	// closes h1's condition.
	f.handle(record(t, alertsTopic, spo2Alert("a2", "pat-1"), 10, before))
	f.handle(record(t, clearsTopic, clearOf(spo2Alert("a1", "pat-1")), 10, before))
	if err := h.acknowledge(c, c.current(), false); err != nil {
		t.Fatal(err)
	}
	f.handle(record(t, clearsTopic, clearOf(spo2Alert("a2", "pat-1")), 11, before))
	f.handle(record(t, clearsTopic, clearOf(spo2Alert("a2", "pat-1")), 12, before)) // a retried close
	f.handle(record(t, clearsTopic, &pulsesyncv1.AlertCleared{AlertId: "a2"}, 13, before))
	f.handle(record(t, clearsTopic, clearedAt(clearOf(hrAlert("z1", "pat-1")), start), 14, before))
	f.handle(record(t, alertsTopic, hrAlert("z1", "pat-1"), 11, before))
	want := []string{"alert:a2", "cleared:a1", "subscribed:h1:a2", "cleared:a2", "cleared:z1", "alert:z1", "cleared:z1"}
	if got := drain(t, c); !slices.Equal(got, want) {
		t.Errorf("events = %v, want %v", got, want)
	}
	if n := testutil.ToFloat64(h.m.liveInvalid.WithLabelValues(clearsTopic, "repeated")); n != 1 {
		t.Errorf("%v clears counted repeated, want a2's retried close", n)
	}
	if n := testutil.ToFloat64(h.m.liveInvalid.WithLabelValues(clearsTopic, "malformed")); n != 1 {
		t.Errorf("%v clears counted malformed, want the one with no patient", n)
	}
	if err := h.acknowledge(c, c.current(), false); err != nil {
		t.Fatal(err)
	}
	if got := drain(t, c); !slices.Equal(got, []string{"subscribed"}) {
		t.Errorf("ack = %v, want nothing open", got)
	}

	// A condition with no alert within the lookback is dropped, and so are
	// the clears. Live records are dated when the API read them.
	f.handle(record(t, alertsTopic, hrAlert("h2", "pat-1"), 5, before)) // read at startup, so dated before
	drain(t, c)
	h.now = func() time.Time { return before.Add(h.lookback + time.Second) }
	if err := h.acknowledge(c, c.current(), false); err != nil {
		t.Fatal(err)
	}
	if got := drain(t, c); !slices.Equal(got, []string{"subscribed"}) {
		t.Errorf("ack past the lookback = %v, want nothing open", got)
	}
	h.now = func() time.Time { return start.Add(h.lookback + time.Second) }
	h.pruneOpen()
	if len(h.open) != 0 || len(h.closed) != 0 {
		t.Errorf("open = %v and closed = %v after pruning, want both empty", h.open, h.closed)
	}
}

func TestALateAlertLeavesANewerOneOpen(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	h.add(c, "uid-1")
	f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
	now := time.Now()
	// a's produce was held up past its condition's close: the closer cleared
	// it, a new breach raised b, and a landed after b.
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("b", "pat-1"), now), 1, now))
	f.handle(record(t, clearsTopic, clearedAt(clearOf(spo2Alert("a", "pat-1")), now.Add(-time.Second)), 1, now))
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("a", "pat-1"), now.Add(-time.Minute)), 2, now))
	if err := h.acknowledge(c, &pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}}, true); err != nil {
		t.Fatal(err)
	}
	if got := drain(t, c); !slices.Equal(got, []string{"subscribed:b"}) {
		t.Errorf("ack = %v, want b still open", got)
	}
}

// TestALateOlderAlertDoesntReplaceANewerOne: a1's produce was held up past
// its renotify, a2, so a1 lands after it, and then a2's clear closes the
// condition (#107).
func TestALateOlderAlertDoesntReplaceANewerOne(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	h.add(c, "uid-1")
	f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
	now := time.Now()
	if err := h.acknowledge(c, &pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}}, true); err != nil {
		t.Fatal(err)
	}
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("a2", "pat-1"), now), 1, now))
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("a1", "pat-1"), now.Add(-5*time.Minute)), 2, now))
	if err := h.acknowledge(c, c.current(), false); err != nil {
		t.Fatal(err)
	}
	f.handle(record(t, clearsTopic, clearOf(spo2Alert("a2", "pat-1")), 1, now))
	if err := h.acknowledge(c, c.current(), false); err != nil {
		t.Fatal(err)
	}
	// a1 still reaches subscribers; clients apply the same rule.
	want := []string{"subscribed", "alert:a2", "alert:a1", "subscribed:a2", "cleared:a2", "subscribed"}
	if got := drain(t, c); !slices.Equal(got, want) {
		t.Errorf("events = %v, want %v", got, want)
	}
}

// TestALateAlertDoesntReopenAClosedCondition: a1's produce was held up past
// its renotify, a2, and past a2's clear, which closed the condition. The
// workers clear only a condition's latest alert, so a1 has no clear of its
// own.
func TestALateAlertDoesntReopenAClosedCondition(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	h.add(c, "uid-1")
	f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
	now := time.Now()
	if err := h.acknowledge(c, &pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}}, true); err != nil {
		t.Fatal(err)
	}
	// a2's clear is stamped by Redis's clock, here well ahead of the
	// workers': only the workers' detected_at are compared.
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("a2", "pat-1"), now.Add(-2*time.Minute)), 1, now))
	f.handle(record(t, clearsTopic, clearedAt(clearOf(spo2Alert("a2", "pat-1")), now.Add(time.Hour)), 1, now))
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("a1", "pat-1"), now.Add(-7*time.Minute)), 2, now))
	if err := h.acknowledge(c, c.current(), false); err != nil {
		t.Fatal(err)
	}
	// a1 still reaches subscribers, followed by a clear naming it, so they
	// don't reopen the condition either.
	want := []string{"subscribed", "alert:a2", "cleared:a2", "alert:a1", "cleared:a1", "subscribed"}
	if got := drain(t, c); !slices.Equal(got, want) {
		t.Fatalf("events = %v, want %v", got, want)
	}
	if n := testutil.ToFloat64(h.m.liveLateAlerts); n != 1 {
		t.Errorf("%v late alerts counted, want a1", n)
	}

	// A new breach after a2, however far behind Redis's clock, reopens it.
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("b1", "pat-1"), now.Add(-time.Minute)), 3, now))
	if err := h.acknowledge(c, c.current(), false); err != nil {
		t.Fatal(err)
	}
	if got := drain(t, c); !slices.Equal(got, []string{"alert:b1", "subscribed:b1"}) {
		t.Errorf("events = %v, want b1 open", got)
	}
}

func TestLateAlertClearNamesTheAlert(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	h.add(c, "uid-1")
	c.subscribe(&pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}})
	now := time.Now()
	closed := now.Add(-time.Minute)
	h.alerted(detectedAt(hrAlert("a2", "pat-1"), now.Add(-2*time.Minute)), now, liveEvent{}, false)
	h.cleared(clearedAt(clearOf(hrAlert("a2", "pat-1")), closed), now, liveEvent{}, false)
	a1 := detectedAt(hrAlert("a1", "pat-1"), now.Add(-7*time.Minute))
	h.alerted(a1, now, liveEvent{kind: alertsTopic, patientID: "pat-1", data: []byte(`{"alert":{}}`)}, true)
	if len(c.out) != 2 {
		t.Fatalf("%d events queued, want the alert and a clear", len(c.out))
	}
	<-c.out // the alert
	var ev pulsesyncv1.LiveEvent
	if err := protojson.Unmarshal(<-c.out, &ev); err != nil {
		t.Fatal(err)
	}
	want := clearedAt(clearOf(a1), closed)
	if got := ev.GetAlertCleared(); !proto.Equal(got, want) {
		t.Errorf("clear = %v, want %v", got, want)
	}
}

// TestDeviceConditionsKeepArrivalOrder: a patient's devices share one
// device-connection condition, each alerting and clearing on its own, so
// neither the latest-detected rule nor late-alert suppression applies.
func TestDeviceConditionsKeepArrivalOrder(t *testing.T) {
	disconnected := func(id string, at time.Time) *pulsesyncv1.Alert {
		return detectedAt(&pulsesyncv1.Alert{
			AlertId: id, PatientId: "pat-1", Metric: pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION, Severity: pulsesyncv1.Severity_SEVERITY_WARNING,
		}, at)
	}
	now := time.Now()
	open := func(h *hub) []string {
		h.alertsMu.Lock()
		defer h.alertsMu.Unlock()
		var ids []string
		for _, a := range h.openAlerts([]string{"pat-1"}) {
			ids = append(ids, a.GetAlertId())
		}
		return ids
	}
	// Device Y went silent before X, but its alert arrived after X's.
	h := testHub()
	h.alerted(disconnected("x", now), now, liveEvent{}, false)
	h.alerted(disconnected("y", now.Add(-time.Minute)), now, liveEvent{}, false)
	if got := open(h); !slices.Equal(got, []string{"y"}) {
		t.Errorf("open = %v, want y, the latest to arrive", got)
	}
	// X reconnected, clearing its alert, before Y's arrived.
	h = testHub()
	h.alerted(disconnected("x", now), now, liveEvent{}, false)
	x := clearOf(disconnected("x", now))
	h.cleared(x, now, liveEvent{}, false)
	h.alerted(disconnected("y", now.Add(-time.Minute)), now, liveEvent{}, false)
	if got := open(h); !slices.Equal(got, []string{"y"}) {
		t.Errorf("open = %v, want y still disconnected", got)
	}
}

// TestDetectedAtOrdering covers the edges of keeping the alert detected
// latest (#107): a tie replaces, an alert without hops doesn't replace one
// with them, and a worker clock running fast outranks later alerts, as it
// does on clients, and is counted.
func TestDetectedAtOrdering(t *testing.T) {
	now := time.Now()
	for name, tc := range map[string]struct {
		held, next *pulsesyncv1.Alert
		want       string
		future     float64
	}{
		"tie":        {detectedAt(spo2Alert("x", "pat-1"), now), detectedAt(spo2Alert("y", "pat-1"), now), "y", 0},
		"no hops":    {detectedAt(spo2Alert("x", "pat-1"), now), spo2Alert("y", "pat-1"), "x", 0},
		"fast clock": {detectedAt(spo2Alert("x", "pat-1"), now.Add(time.Hour)), detectedAt(spo2Alert("y", "pat-1"), now.Add(time.Minute)), "x", 1},
		"later":      {detectedAt(spo2Alert("x", "pat-1"), now), detectedAt(spo2Alert("y", "pat-1"), now.Add(time.Minute)), "y", 0},
	} {
		t.Run(name, func(t *testing.T) {
			h := testHub()
			f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
			f.now = func() time.Time { return now }
			f.handle(record(t, alertsTopic, tc.held, 1, now))
			f.now = func() time.Time { return now.Add(2 * time.Minute) }
			f.handle(record(t, alertsTopic, tc.next, 2, now))
			h.alertsMu.Lock()
			got := h.openAlerts([]string{"pat-1"})
			h.alertsMu.Unlock()
			if len(got) != 1 || got[0].GetAlertId() != tc.want {
				t.Errorf("open = %v, want %s", got, tc.want)
			}
			if n := testutil.ToFloat64(h.m.liveFutureAlerts); n != tc.future {
				t.Errorf("%v alerts counted as from the future, want %v", n, tc.future)
			}
		})
	}
}

func TestHubCapsAUsersConnections(t *testing.T) {
	h := testHub()
	now := time.Now()
	h.now = func() time.Time { return now }
	conns := make([]*liveConn, maxUserConnections)
	for i := range conns {
		conns[i] = newLiveConn()
		if !h.add(conns[i], "uid-1") {
			t.Fatalf("connection %d of %d refused", i+1, maxUserConnections)
		}
	}
	// Every one is answering pings: the newer one is refused, so a stolen
	// token can't end the user's feed.
	if h.add(newLiveConn(), "uid-1") {
		t.Error("a connection past the cap was added while every other was live")
	}
	if !h.add(newLiveConn(), "uid-2") {
		t.Error("another user's connection was refused")
	}
	// The oldest stopped answering pings (a dropped network): it's closed
	// for the newer one.
	conns[0].alive.Store(now.Add(-pingInterval - writeTimeout - time.Second).UnixNano())
	if !h.add(newLiveConn(), "uid-1") {
		t.Fatal("a connection was refused for one that stopped answering pings")
	}
	select {
	case r := <-conns[0].kill:
		if r.code != closeSuperseded {
			t.Errorf("the dead connection closed with %d, want 4409", r.code)
		}
	default:
		t.Error("the dead connection wasn't closed")
	}
	for i, c := range conns[1:] {
		if len(c.kill) > 0 {
			t.Errorf("live connection %d was closed", i+1)
		}
	}
	// It's removed when its serve returns; that's harmless after the close.
	h.remove(conns[0], "uid-1")
	if n := len(h.users["uid-1"].conns); n != maxUserConnections {
		t.Errorf("uid-1 has %d connections, want %d", n, maxUserConnections)
	}
}

// TestALateAlertAfterItsNewerOnesClear: a2's clear lands first, then a2
// itself, then a1, held up longest; a1 doesn't reopen the condition.
func TestALateAlertAfterItsNewerOnesClear(t *testing.T) {
	h := testHub()
	f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
	now := time.Now()
	f.handle(record(t, clearsTopic, clearedAt(clearOf(spo2Alert("a2", "pat-1")), now), 1, now))
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("a2", "pat-1"), now.Add(-2*time.Minute)), 1, now))
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("a1", "pat-1"), now.Add(-7*time.Minute)), 2, now))
	h.alertsMu.Lock()
	got := h.openAlerts([]string{"pat-1"})
	h.alertsMu.Unlock()
	if len(got) != 0 {
		t.Errorf("open = %v, want nothing", got)
	}
}

// TestAFastClockDoesntHoldBackANewBreach: the worker that raised a2 ran
// three minutes fast; a correct worker detects a new breach after a2's
// clear, but before a2's detected_at.
func TestAFastClockDoesntHoldBackANewBreach(t *testing.T) {
	h := testHub()
	f := newFeed(h, 10*time.Minute, h.m, slog.New(slog.DiscardHandler))
	now := time.Now()
	f.now = func() time.Time { return now }
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("a2", "pat-1"), now.Add(3*time.Minute)), 1, now))
	f.handle(record(t, clearsTopic, clearedAt(clearOf(spo2Alert("a2", "pat-1")), now.Add(time.Minute)), 1, now))
	f.now = func() time.Time { return now.Add(90 * time.Second) }
	f.handle(record(t, alertsTopic, detectedAt(spo2Alert("b1", "pat-1"), now.Add(90*time.Second)), 2, now))
	h.alertsMu.Lock()
	got := h.openAlerts([]string{"pat-1"})
	h.alertsMu.Unlock()
	if len(got) != 1 || got[0].GetAlertId() != "b1" {
		t.Errorf("open = %v, want b1", got)
	}
}

// TestUserAckBucketOutlivesConnections: a user's acks share one bucket, which
// reconnecting doesn't refill.
func TestUserAckBucketOutlivesConnections(t *testing.T) {
	h := testHub()
	now := time.Now()
	h.now = func() time.Time { return now }
	c := newLiveConn()
	h.add(c, "uid-1")
	for i := range userAckBurst {
		if !h.allowAck("uid-1", now) {
			t.Fatalf("ack %d of the burst refused", i+1)
		}
	}
	h.remove(c, "uid-1")
	h.pruneUsers()
	h.add(newLiveConn(), "uid-1")
	if h.allowAck("uid-1", now) {
		t.Error("reconnecting refilled the user's bucket")
	}
	if !h.allowAck("uid-2", now) {
		t.Error("another user's ack was refused")
	}
	h.now = func() time.Time { return now.Add(time.Hour) }
	h.users["uid-1"].conns = nil
	h.pruneUsers()
	if _, ok := h.users["uid-1"]; ok {
		t.Error("a user with no connections and a full bucket wasn't pruned")
	}
}

// TestAckIsSplitIntoPartsThatFit acks a subscription whose patient IDs and
// open conditions are several times the limit for one message (#73).
func TestAckIsSplitIntoPartsThatFit(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	h.add(c, "uid-1")
	now := time.Now()
	var ids, wantAlerts []string
	for i := range maxSubscribedPatients {
		id := fmt.Sprintf("pat-%03d-%s", i, strings.Repeat("x", 100))
		ids = append(ids, id)
		if i%5 == 0 {
			for _, a := range []*pulsesyncv1.Alert{hrAlert("h"+id, id), spo2Alert("s"+id, id)} {
				h.alerted(detectedAt(a, now), now, liveEvent{}, false)
				wantAlerts = append(wantAlerts, a.GetAlertId())
			}
		}
	}
	if err := h.acknowledge(c, &pulsesyncv1.LiveSubscribe{PatientIds: ids}, true); err != nil {
		t.Fatal(err)
	}
	// Newer than the ack, so queued after every part.
	h.alerted(detectedAt(spo2Alert("new", ids[1]), now), now, liveEvent{kind: alertsTopic, patientID: ids[1], data: []byte(`{"alert":{"alertId":"new"}}`)}, true)

	var gotIDs, gotAlerts []string
	parts := 0
	for len(c.out) > 0 {
		b := <-c.out
		var ev pulsesyncv1.LiveEvent
		if err := protojson.Unmarshal(b, &ev); err != nil {
			t.Fatal(err)
		}
		s := ev.GetSubscribed()
		if s == nil {
			if parts == 0 || len(c.out) > 0 || ev.GetAlert().GetAlertId() != "new" {
				t.Fatalf("got %s after %d parts, want only the new alert after the last part", b, parts)
			}
			break
		}
		parts++
		if len(b) > maxAckMessage {
			t.Errorf("part %d is %d bytes, over %d", parts, len(b), maxAckMessage)
		}
		// Packed, not just halved until each fits, which leaves parts as
		// small as half the limit and encodes the ack again at every step.
		if len(c.out) > 1 && len(b) < 12<<10 {
			t.Errorf("part %d is %d bytes, want parts but the last packed near %d", parts, len(b), maxAckMessage)
		}
		gotIDs = append(gotIDs, s.GetPatientIds()...)
		for _, a := range s.GetOpenAlerts() {
			gotAlerts = append(gotAlerts, a.GetAlertId())
		}
		if last := len(c.out) == 1; s.GetMore() == last {
			t.Errorf("part %d has more = %v, want it on every part but the last", parts, s.GetMore())
		}
	}
	if parts < 2 {
		t.Errorf("ack sent in %d parts, want it split", parts)
	}
	if !slices.Equal(gotIDs, ids) {
		t.Errorf("the parts list %d patient IDs, want the %d subscribed, in order", len(gotIDs), len(ids))
	}
	// Sorted by patient, then heart rate before SpO2.
	if !slices.Equal(gotAlerts, wantAlerts) {
		t.Errorf("the parts hold %d open alerts, want the %d open, in order", len(gotAlerts), len(wantAlerts))
	}
}

func TestAckLimiter(t *testing.T) {
	now := time.Now()
	l := newAckLimiter(now, ackRate, ackBurst)
	for i := range ackBurst {
		if !l.allow(now) {
			t.Fatalf("request %d of the burst refused", i+1)
		}
	}
	if l.allow(now) {
		t.Error("a request past the burst was allowed")
	}
	if !l.allow(now.Add(time.Second / ackRate)) {
		t.Error("a request a token's time later was refused")
	}
	if l.allow(now.Add(time.Second / ackRate)) {
		t.Error("two requests were allowed on one token")
	}
	later := now.Add(time.Hour)
	for i := range ackBurst {
		if !l.allow(later) {
			t.Fatalf("request %d after an idle hour refused, want a full burst", i+1)
		}
	}
	if l.allow(later) {
		t.Error("the bucket refilled past its burst")
	}
}

func TestFeedDatesRecordsNoLaterThanNow(t *testing.T) {
	f := newFeed(testHub(), 5*time.Minute, newMetrics(), slog.New(slog.DiscardHandler))
	f.replay = newReplay(kadm.ListedOffsets{}, listed(alertsTopic, map[int32]int64{0: 10}))
	now := time.Now()
	for _, tc := range []struct {
		offset   int64
		ts, want time.Time
		live     bool
	}{
		{5, now.Add(-time.Minute), now.Add(-time.Minute), false},
		{5, now.Add(time.Hour), now, false},  // a producer clock running fast
		{10, now.Add(-time.Hour), now, true}, // or slow
	} {
		at, live := f.at(&kgo.Record{Topic: alertsTopic, Offset: tc.offset, Timestamp: tc.ts}, now)
		if !at.Equal(tc.want) || live != tc.live {
			t.Errorf("at(offset %d, %v) = %v, %v; want %v, %v", tc.offset, tc.ts, at, live, tc.want, tc.live)
		}
	}
}

func TestAckComesBeforeTheNewSubscriptionsEvents(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	h.add(c, "uid-1")
	h.publish(liveEvent{kind: "telemetry", patientID: "pat-1", data: []byte(`{"telemetry":{}}`)}) // not subscribed yet
	if err := h.acknowledge(c, &pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}}, true); err != nil {
		t.Fatal(err)
	}
	h.publish(liveEvent{kind: "telemetry", patientID: "pat-1", data: []byte(`{"telemetry":{}}`)})
	if got := drain(t, c); !slices.Equal(got, []string{"subscribed", "other"}) {
		t.Errorf("queued %v, want the ack, then the frame", got)
	}
}

func TestReplayIsDoneOnceEveryPartitionIsRead(t *testing.T) {
	// Partition 0 has records 5 to 9 to read; partition 1 none.
	r := newReplay(listed(alertsTopic, map[int32]int64{0: 5, 1: 3}), listed(alertsTopic, map[int32]int64{0: 10, 1: 3}))
	done := func() bool {
		select {
		case <-r.done:
			return true
		default:
			return false
		}
	}
	r.saw(&kgo.Record{Topic: alertsTopic, Partition: 0, Offset: 8})
	r.saw(&kgo.Record{Topic: clearsTopic, Partition: 0, Offset: 9})
	if done() {
		t.Fatal("done before the last record")
	}
	r.saw(&kgo.Record{Topic: alertsTopic, Partition: 0, Offset: 9})
	if !done() {
		t.Error("not done after the last record")
	}
	r.saw(&kgo.Record{Topic: alertsTopic, Partition: 0, Offset: 10}) // a live record after
	if empty := newReplay(listed(alertsTopic, map[int32]int64{0: 4}), listed(alertsTopic, map[int32]int64{0: 4})); !func() bool {
		select {
		case <-empty.done:
			return true
		default:
			return false
		}
	}() {
		t.Error("a replay with nothing to read isn't done")
	}
}
