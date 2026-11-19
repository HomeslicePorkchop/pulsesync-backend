package api

import (
	"log/slog"
	"maps"
	"slices"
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
	h.add(c)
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
	h.add(c)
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
	h.add(c)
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
