package workers

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

func newTestSweeper(ss []silent, publish publishFunc) (*sweeper, *[]silent) {
	var marked []silent
	return &sweeper{
		take: func(context.Context, int64, time.Duration, time.Time) (takenDevices, error) {
			taken := ss
			ss = nil
			return takenDevices{silent: taken, scanned: len(taken)}, nil
		},
		upTo:    func() time.Time { return testTime.Add(6 * time.Second) },
		publish: publish,
		markDown: func(_ context.Context, s []silent, _ time.Duration) ([]bool, error) {
			marked = append(marked, s...)
			ours := make([]bool, len(s))
			for i := range ours {
				ours[i] = true
			}
			return ours, nil
		},
		ids:         newAlertIDs([]byte("test key")),
		timeout:     5 * time.Second,
		renotify:    5 * time.Minute,
		takeOver:    claimTakeOver,
		batch:       sweepBatch,
		stepTimeout: 50 * time.Millisecond,
		now:         func() time.Time { return testTime.Add(7 * time.Second) },
		m:           newMetrics(),
		log:         slog.New(slog.DiscardHandler),
	}, &marked
}

func testSilent(device string, down bool, alerts int) silent {
	return silent{
		deviceID: device, patientID: "sim-pat-00001",
		seen: testTime, sentAt: testTime.Add(-time.Millisecond), ingestedAt: testTime,
		down: down, alerts: alerts, taken: testTime.Add(6 * time.Second),
	}
}

func TestSweeperFlagsSilentDevicesAndRenotifies(t *testing.T) {
	ss := []silent{testSilent("sim-dev-00001", false, 0), testSilent("sim-dev-00002", true, 2)}
	var alerts []*pulsesyncv1.Alert
	var statuses []*pulsesyncv1.DeviceStatus
	s, marked := newTestSweeper(ss, func(a []*pulsesyncv1.Alert, c []*pulsesyncv1.AlertCleared, st []*pulsesyncv1.DeviceStatus) <-chan error {
		if len(c) != 0 {
			t.Errorf("published clears %v", c)
		}
		alerts, statuses = a, st
		done := make(chan error, 1)
		done <- nil
		return done
	})
	if n, err := s.sweep(t.Context()); err != nil || n != 2 {
		t.Fatalf("sweep() = %d, %v; want 2 taken", n, err)
	}
	// Only the newly silent device changes state; the other renotifies.
	if len(statuses) != 1 || statuses[0].GetDeviceId() != "sim-dev-00001" ||
		statuses[0].GetState() != pulsesyncv1.DeviceState_DEVICE_STATE_DISCONNECTED ||
		!statuses[0].GetLastSeenAt().AsTime().Equal(testTime) || !statuses[0].GetDetectedAt().AsTime().Equal(testTime.Add(7*time.Second)) {
		t.Errorf("statuses = %v, want sim-dev-00001 disconnected, last seen at testTime, detected 7 s later", statuses)
	}
	if len(alerts) != 2 {
		t.Fatalf("published %d alerts, want one per device", len(alerts))
	}
	for i, a := range alerts {
		if a.GetMetric() != pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION || a.GetSeverity() != pulsesyncv1.Severity_SEVERITY_WARNING ||
			a.GetPatientId() != "sim-pat-00001" || a.GetValue() != 7 || a.GetThreshold() != 5 || a.GetWindow() != nil {
			t.Errorf("alert %d = %v, want a device connection warning, 7 s silent over a 5 s timeout", i, a)
		}
		h := a.GetHops()
		if !h.GetSentAt().AsTime().Equal(ss[i].sentAt) || !h.GetIngestedAt().AsTime().Equal(testTime) ||
			h.GetConsumedAt() != nil || !h.GetDetectedAt().AsTime().Equal(testTime.Add(7*time.Second)) {
			t.Errorf("alert %d hops = %v, want the last frame's sent and ingested times and the detection time", i, h)
		}
	}
	if want := s.ids.disconnectID("sim-dev-00002", "sim-pat-00001", testTime, 2); alerts[1].GetAlertId() != want {
		t.Errorf("renotify alert ID = %s, want the silence's third (%s)", alerts[1].GetAlertId(), want)
	}
	if alerts[0].GetAlertId() == alerts[1].GetAlertId() {
		t.Error("two devices' alerts share an ID")
	}
	if len(*marked) != 2 || (*marked)[0].alertID != alerts[0].GetAlertId() || (*marked)[1].alertID != alerts[1].GetAlertId() {
		t.Errorf("marked %v down, want both with their alert IDs", *marked)
	}
	if testutil.ToFloat64(s.m.disconnects) != 1 || testutil.ToFloat64(s.m.alerts.WithLabelValues("device_connection", "warning")) != 2 {
		t.Error("want 1 disconnect and 2 device connection alerts counted")
	}
	var pb dto.Metric
	if err := s.m.disconnectDelay.Write(&pb); err != nil {
		t.Fatal(err)
	}
	if n, sum := pb.GetHistogram().GetSampleCount(), pb.GetHistogram().GetSampleSum(); n != 1 || sum != 7 {
		t.Errorf("detect delay = %d observations summing to %v s, want one of 7 s", n, sum)
	}
}

// A sweep whose device another sweep took again (after a slow publish)
// doesn't count it: that sweep publishes it too and counts it.
func TestSweeperCountsOnlyTheDevicesItMarked(t *testing.T) {
	ss := []silent{testSilent("sim-dev-00001", false, 0), testSilent("sim-dev-00002", false, 0)}
	s, _ := newTestSweeper(ss, func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
		done := make(chan error, 1)
		done <- nil
		return done
	})
	s.markDown = func(context.Context, []silent, time.Duration) ([]bool, error) { return []bool{false, true}, nil }
	if _, err := s.sweep(t.Context()); err != nil {
		t.Fatal(err)
	}
	var pb dto.Metric
	if err := s.m.disconnectDelay.Write(&pb); err != nil {
		t.Fatal(err)
	}
	if testutil.ToFloat64(s.m.disconnects) != 1 || testutil.ToFloat64(s.m.alerts.WithLabelValues("device_connection", "warning")) != 1 ||
		pb.GetHistogram().GetSampleCount() != 1 {
		t.Error("want only the device this sweep marked counted")
	}
}

func TestSweeperKeepsDevicesItCouldNotPublish(t *testing.T) {
	for name, publish := range map[string]publishFunc{
		"failed": func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
			done := make(chan error, 1)
			done <- errors.New("kafka down")
			return done
		},
		"timed out": func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
			return make(chan error, 1)
		},
	} {
		s, marked := newTestSweeper([]silent{testSilent("sim-dev-00001", false, 0)}, publish)
		if _, err := s.sweep(t.Context()); err == nil {
			t.Errorf("%s publish: sweep() succeeded", name)
		}
		if len(*marked) != 0 || testutil.ToFloat64(s.m.disconnects) != 0 {
			t.Errorf("%s publish: marked %v down", name, *marked)
		}
	}
}

func TestSweeperWaitsForAPendingPublish(t *testing.T) {
	release := make(chan error, 1)
	published := 0
	s, marked := newTestSweeper([]silent{testSilent("sim-dev-00001", false, 0)}, func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
		published++
		return release
	})
	if _, err := s.sweep(t.Context()); err == nil || errors.Is(err, errPending) {
		t.Fatalf("first late sweep() = %v, want it reported", err)
	}
	if _, err := s.sweep(t.Context()); !errors.Is(err, errSweepPending) {
		t.Fatalf("second late sweep() = %v, want errSweepPending", err)
	}
	release <- nil
	if n, err := s.sweep(t.Context()); err != nil || n != 1 || published != 1 || len(*marked) != 1 {
		t.Errorf("sweep() = %d, %v after %d publishes, marking %v; want the pending device marked", n, err, published, *marked)
	}
}

func TestSweeperRunsUntilCancelled(t *testing.T) {
	s, marked := newTestSweeper([]silent{testSilent("sim-dev-00001", false, 0)}, publishTo(nil, func(context.Context, ...*kgo.Record) kgo.ProduceResults {
		return kgo.ProduceResults{{}}
	}))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		s.run(ctx, 10*time.Millisecond)
		close(done)
	}()
	waitFor(t, func() bool { return testutil.ToFloat64(s.m.disconnects) == 1 })
	cancel()
	<-done
	if len(*marked) != 1 {
		t.Errorf("marked %v down", *marked)
	}
}

// A full batch of due devices that were all dropped or expired (nothing
// taken) still means more may be due: the sweep carries on in the same tick.
func TestSweeperCarriesOnPastAFullBatchOfNothing(t *testing.T) {
	s, marked := newTestSweeper(nil, publishTo(nil, func(context.Context, ...*kgo.Record) kgo.ProduceResults {
		return kgo.ProduceResults{{}}
	}))
	s.batch = 2
	takes := 0
	s.take = func(context.Context, int64, time.Duration, time.Time) (takenDevices, error) {
		switch takes++; takes {
		case 1:
			return takenDevices{scanned: 2, dropped: []string{"sim-dev-00009"}}, nil
		case 2:
			return takenDevices{silent: []silent{testSilent("sim-dev-00001", false, 0)}, scanned: 1}, nil
		}
		return takenDevices{}, nil
	}
	s.sweepDue(t.Context())
	if takes != 2 || len(*marked) != 1 {
		t.Errorf("took %d times, marking %v; want the second take after a full batch of nothing", takes, *marked)
	}
}

func TestPublishToSendsStatusesToTheirTopic(t *testing.T) {
	var got []*kgo.Record
	publish := publishTo(nil, func(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
		got = rs
		return kgo.ProduceResults{{}}
	})
	st := &pulsesyncv1.DeviceStatus{DeviceId: "sim-dev-00001", State: pulsesyncv1.DeviceState_DEVICE_STATE_ONLINE}
	if err := <-publish(nil, nil, []*pulsesyncv1.DeviceStatus{st}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Topic != DeviceStatusTopic || string(got[0].Key) != "sim-dev-00001" {
		t.Fatalf("records = %v, want the status on %s keyed by device", got, DeviceStatusTopic)
	}
	var back pulsesyncv1.DeviceStatus
	if err := proto.Unmarshal(got[0].Value, &back); err != nil || !proto.Equal(&back, st) {
		t.Errorf("record value = %v, %v; want %v", &back, err, st)
	}
}

func TestReconnectedClearsTheSilencesAlerts(t *testing.T) {
	h := &heartbeats{ids: newAlertIDs([]byte("test key"))}
	silentSince := time.UnixMicro(1762430400123456)
	// The ID the sweep gave the silence's second alert, whose publish the
	// frame overtook.
	s, _ := newTestSweeper(nil, nil)
	sent := silent{deviceID: "sim-dev-00001", patientID: "sim-pat-00001", seen: silentSince, down: true, alerts: 1}
	inflight := s.alert(sent, testTime, timestamppb.New(testTime)).GetAlertId()
	for name, tc := range map[string]struct {
		back string
		want []string
	}{
		"published":             {"sim-pat-00001|1762430400123456|aa|", []string{"aa"}},
		"first still in flight": {"sim-pat-00001|1762430400123456||1", []string{inflight}},
		// The renotify in flight may never be published, leaving aa open.
		"renotify in flight": {"sim-pat-00001|1762430400123456|aa|1", []string{"aa", inflight}},
	} {
		r, ok := parseBack(tc.back)
		if !ok {
			t.Fatalf("%s: parseBack rejected what seenScript writes", name)
		}
		r.deviceID, r.seen = "sim-dev-00001", testTime.Add(time.Minute)
		statuses, cleared := h.reconnected([]reconnect{r}, testTime.Add(61*time.Second))
		if len(statuses) != 1 || statuses[0].GetState() != pulsesyncv1.DeviceState_DEVICE_STATE_ONLINE ||
			!statuses[0].GetLastSeenAt().AsTime().Equal(testTime.Add(time.Minute)) ||
			!statuses[0].GetDetectedAt().AsTime().Equal(testTime.Add(61*time.Second)) {
			t.Errorf("%s: statuses = %v, want the device online, last seen at its new frame", name, statuses)
		}
		var got []string
		for _, c := range cleared {
			got = append(got, c.GetAlertId())
			if c.GetPatientId() != "sim-pat-00001" || c.GetMetric() != pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION ||
				c.GetSeverity() != pulsesyncv1.Severity_SEVERITY_WARNING {
				t.Errorf("%s: cleared %v, want the patient's device connection warning", name, c)
			}
		}
		if strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Errorf("%s: cleared %v, want %v", name, got, tc.want)
		}
	}
}

func TestParseBackAndTakenRejectGarbage(t *testing.T) {
	for _, s := range []string{"", "p|1|a", "|1|a|", "p|x|a|", "p|1|a|x", "p|1|a|-1", "p|1||", "p|1|a|0|0"} {
		if _, ok := parseBack(s); ok {
			t.Errorf("parseBack(%q) accepted it", s)
		}
	}
	good := []string{"p", "1", "2", "3", "down", "1", "4"}
	if s, ok := parseTaken("d", good); !ok || !s.down || s.alerts != 1 || !s.taken.Equal(time.UnixMilli(4)) {
		t.Errorf("parseTaken(%v) = %+v, %v", good, s, ok)
	}
	for _, i := range []int{1, 2, 3, 5, 6} {
		bad := append([]string(nil), good...)
		bad[i] = "x"
		if _, ok := parseTaken("d", bad); ok {
			t.Errorf("parseTaken(%v) accepted it", bad)
		}
	}
	if _, ok := parseTaken("d", good[:6]); ok {
		t.Error("parseTaken accepted a short reply")
	}
}

func TestDisconnectIDsAreStableAndDistinct(t *testing.T) {
	k := newAlertIDs([]byte("test key"))
	a := k.disconnectID("sim-dev-00001", "sim-pat-00001", testTime, 0)
	if a != k.disconnectID("sim-dev-00001", "sim-pat-00001", testTime, 0) {
		t.Error("the same silence gave different IDs; a retried sweep would alert twice")
	}
	for name, other := range map[string]string{
		"renotify":      k.disconnectID("sim-dev-00001", "sim-pat-00001", testTime, 1),
		"later silence": k.disconnectID("sim-dev-00001", "sim-pat-00001", testTime.Add(time.Microsecond), 0),
		"other device":  k.disconnectID("sim-dev-00002", "sim-pat-00001", testTime, 0),
		"other patient": k.disconnectID("sim-dev-00001", "sim-pat-00002", testTime, 0),
	} {
		if other == a {
			t.Errorf("%s shares the alert ID", name)
		}
	}
}

func TestProcessAnnouncesReconnects(t *testing.T) {
	var steps []string
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		steps = append(steps, "write")
		return []bool{true}, 0, nil
	})
	back, _ := parseBack("sim-pat-00001|1762430400123456|aa|")
	back.deviceID, back.seen = "sim-dev-00001", testTime
	c.heartbeats = &heartbeats{
		seen: func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]reconnect, error) {
			steps = append(steps, "heartbeat")
			return []reconnect{back}, nil
		},
		done: func(_ context.Context, rs []reconnect) error {
			steps = append(steps, "done")
			if len(rs) != 1 || rs[0].back != back.back {
				t.Errorf("done(%v), want the reconnect", rs)
			}
			return nil
		},
		ids: newAlertIDs([]byte("test key")),
	}
	c.publish = func(alerts []*pulsesyncv1.Alert, cleared []*pulsesyncv1.AlertCleared, statuses []*pulsesyncv1.DeviceStatus) <-chan error {
		steps = append(steps, "publish")
		if len(alerts) != 0 || len(cleared) != 1 || len(statuses) != 1 {
			t.Errorf("published %d alerts, %d clears, %d statuses; want the reconnect's clear and status", len(alerts), len(cleared), len(statuses))
		}
		done := make(chan error, 1)
		done <- nil
		return done
	}
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime) {
		t.Fatal("process() = false")
	}
	if want := "write,heartbeat,publish,done"; strings.Join(steps, ",") != want {
		t.Errorf("steps = %v, want %s", steps, want)
	}
	if testutil.ToFloat64(c.m.reconnects) != 1 || testutil.ToFloat64(c.m.cleared.WithLabelValues("device_connection", "warning")) != 1 {
		t.Error("want 1 reconnect and its clear counted")
	}
}

// Alerts and a reconnect in one batch go out in one publish, and both are
// marked done after it.
func TestProcessPublishesAlertsAndReconnectsTogether(t *testing.T) {
	var steps []string
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		return []bool{true}, 0, nil
	})
	c.rules = testRules([]Rule{spo2Critical}, nil)
	back, _ := parseBack("sim-pat-00001|1762430400123456|aa|")
	back.deviceID, back.seen = "sim-dev-00001", testTime
	c.heartbeats = &heartbeats{
		seen: func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]reconnect, error) {
			return []reconnect{back}, nil
		},
		done: func(context.Context, []reconnect) error { steps = append(steps, "done"); return nil },
		ids:  newAlertIDs([]byte("test key")),
	}
	c.publish = func(alerts []*pulsesyncv1.Alert, cleared []*pulsesyncv1.AlertCleared, statuses []*pulsesyncv1.DeviceStatus) <-chan error {
		steps = append(steps, "publish")
		if len(alerts) != 1 || len(cleared) != 1 || len(statuses) != 1 {
			t.Errorf("published %d alerts, %d clears, %d statuses; want one of each", len(alerts), len(cleared), len(statuses))
		}
		done := make(chan error, 1)
		done <- nil
		return done
	}
	c.markSent = func(context.Context, []claim) error { steps = append(steps, "mark sent"); return nil }
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1)}, testTime) {
		t.Fatal("process() = false")
	}
	if want := "publish,mark sent,done"; strings.Join(steps, ",") != want {
		t.Errorf("steps = %v, want %s", steps, want)
	}
}

func TestProcessRetriesTheHeartbeatWrite(t *testing.T) {
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		return []bool{true}, 0, nil
	})
	calls := 0
	c.heartbeats = &heartbeats{seen: func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]reconnect, error) {
		if calls++; calls == 1 {
			return nil, errors.New("redis down")
		}
		return nil, nil
	}}
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{frame()}, testTime) || calls != 2 || testutil.ToFloat64(c.m.redisErrors) != 1 {
		t.Errorf("heartbeat write tried %d times, %v errors counted; want a retry after one failure", calls, testutil.ToFloat64(c.m.redisErrors))
	}
}
