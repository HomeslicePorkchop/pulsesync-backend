package workers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

func TestParseConditionKeyInvertsConditionKey(t *testing.T) {
	for _, r := range []Rule{spo2Critical, hrWarning} {
		patient, got, ok := parseConditionKey(conditionKey("sim-pat-00001", r))
		if !ok || patient != "sim-pat-00001" || got.Metric != r.Metric || got.Severity != r.Severity || got.Window != r.Window {
			t.Errorf("parseConditionKey(conditionKey(%v)) = %q, %+v, %v", r.id(), patient, got, ok)
		}
	}
	for _, k := range []string{
		"", "window:{p}:spo2", "alert:{}:spo2:critical:0s", "alert:{p}:spo2:critical", "alert:{p}:pulse:critical:0s",
		"alert:{p}:spo2:urgent:0s", "alert:{p}:spo2:critical:-5s", "alert:{p}:spo2:critical:5", "alert:{p}:spo2:unspecified:0s",
	} {
		if _, _, ok := parseConditionKey(k); ok {
			t.Errorf("parseConditionKey(%q) accepted a key the workers don't write", k)
		}
	}
}

func newTestCloser(cs []closing, publish publishFunc) (*closer, *[]closing) {
	var closed []closing
	return &closer{
		take: func(context.Context, int64, time.Duration) ([]closing, error) {
			taken := cs
			cs = nil
			return taken, nil
		},
		publish:     publish,
		markClosed:  func(_ context.Context, c []closing) error { closed = append(closed, c...); return nil },
		takeOver:    claimTakeOver,
		batch:       closeBatch,
		stepTimeout: 50 * time.Millisecond,
		m:           newMetrics(),
		log:         slog.New(slog.DiscardHandler),
	}, &closed
}

func TestCloserPublishesThenRemoves(t *testing.T) {
	at := testTime.Add(time.Minute)
	cs := []closing{
		{key: conditionKey("sim-pat-00001", hrWarning), alertID: "aa", at: at},
		{key: "alert:{sim-pat-00002}:bogus", alertID: "bb", at: at},
	}
	var published []*pulsesyncv1.AlertCleared
	c, closed := newTestCloser(cs, func(alerts []*pulsesyncv1.Alert, cleared []*pulsesyncv1.AlertCleared, _ []*pulsesyncv1.DeviceStatus) <-chan error {
		if len(alerts) != 0 {
			t.Errorf("the closer published %d alerts", len(alerts))
		}
		published = cleared
		done := make(chan error, 1)
		done <- nil
		return done
	})
	n, err := c.closeDue(t.Context())
	if err != nil || n != 2 {
		t.Fatalf("closeDue() = %d, %v; want both taken", n, err)
	}
	want := &pulsesyncv1.AlertCleared{
		AlertId: "aa", PatientId: "sim-pat-00001", Metric: pulsesyncv1.Metric_METRIC_HEART_RATE,
		Severity: pulsesyncv1.Severity_SEVERITY_WARNING,
	}
	if len(published) != 1 || published[0].GetWindow().AsDuration() != 30*time.Second || !published[0].GetClearedAt().AsTime().Equal(at) {
		t.Fatalf("published %v, want aa's clear with its 30 s window, cleared at %v", published, at)
	}
	published[0].Window, published[0].ClearedAt = nil, nil
	if !proto.Equal(published[0], want) {
		t.Errorf("published %v, want %v", published[0], want)
	}
	// The malformed key is removed too, without a clear.
	if len(*closed) != 2 {
		t.Errorf("removed %v, want both conditions", *closed)
	}
	if testutil.ToFloat64(c.m.cleared.WithLabelValues("heart_rate", "warning")) != 1 {
		t.Error("the clear wasn't counted")
	}
}

func TestCloserKeepsConditionsItCouldNotPublish(t *testing.T) {
	cs := []closing{{key: conditionKey("sim-pat-00001", spo2Critical), alertID: "aa", at: testTime}}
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
		c, closed := newTestCloser(cs, publish)
		if _, err := c.closeDue(t.Context()); err == nil {
			t.Errorf("%s publish: closeDue() succeeded", name)
		}
		// Left closing in Redis, for the next closer after takeOver.
		if len(*closed) != 0 {
			t.Errorf("%s publish: removed %v", name, *closed)
		}
	}
}

func TestCloserRunsUntilCancelled(t *testing.T) {
	cs := []closing{{key: conditionKey("sim-pat-00001", spo2Critical), alertID: "aa", at: testTime}}
	c, closed := newTestCloser(cs, func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
		done := make(chan error, 1)
		done <- nil
		return done
	})
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		c.run(ctx, 10*time.Millisecond)
		close(stopped)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(c.m.cleared.WithLabelValues("spo2", "critical")) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("run didn't return after cancel")
	}
	if len(*closed) != 1 {
		t.Errorf("removed %v, want the condition", *closed)
	}
}

func TestEvaluateClearsAConditionItReopens(t *testing.T) {
	e := testRules([]Rule{spo2Critical}, nil)
	at := testTime.Add(-time.Second)
	e.claim = func(context.Context, []claim, claimPolicy) ([]granted, error) {
		return []granted{{ok: true, closed: "aa", at: at}}, nil
	}
	out, cleared, err := e.evaluate(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1)}, testTime)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || len(cleared) != 1 {
		t.Fatalf("got %d alerts and %d clears, want one of each", len(out), len(cleared))
	}
	c := cleared[0]
	if c.GetAlertId() != "aa" || c.GetPatientId() != "sim-pat-00001" || c.GetMetric() != pulsesyncv1.Metric_METRIC_SPO2 ||
		c.GetSeverity() != pulsesyncv1.Severity_SEVERITY_CRITICAL || c.Window != nil || !c.GetClearedAt().AsTime().Equal(at) {
		t.Errorf("cleared = %v, want aa's SpO2 critical condition, cleared at %v", c, at)
	}
}

func TestPublishToSendsClearsToTheirTopic(t *testing.T) {
	var records []*kgo.Record
	publish := publishTo(nil, func(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
		records = rs
		return kgo.ProduceResults{{}}
	})
	a := &pulsesyncv1.Alert{AlertId: "aa", PatientId: "p1"}
	c := &pulsesyncv1.AlertCleared{AlertId: "bb", PatientId: "p2"}
	if err := <-publish([]*pulsesyncv1.Alert{a}, []*pulsesyncv1.AlertCleared{c}, nil); err != nil {
		t.Fatal(err)
	}
	if len(records) != 2 || records[0].Topic != AlertsTopic || string(records[0].Key) != "p1" ||
		records[1].Topic != ClearsTopic || string(records[1].Key) != "p2" {
		t.Fatalf("records = %v, want the alert on %s and the clear on %s, keyed by patient", records, AlertsTopic, ClearsTopic)
	}
	var got pulsesyncv1.AlertCleared
	if err := proto.Unmarshal(records[1].Value, &got); err != nil || !proto.Equal(&got, c) {
		t.Errorf("clear record = %v, %v; want %v", &got, err, c)
	}
}

func TestPublishToSignsAlerts(t *testing.T) {
	key := alertsig.NewKey(config.Secret(strings.Repeat("k", 32)))
	var records []*kgo.Record
	publish := publishTo(key, func(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
		records = rs
		return kgo.ProduceResults{{}}
	})
	a := &pulsesyncv1.Alert{AlertId: "aa", PatientId: "p1", Hops: &pulsesyncv1.HopTimestamps{DetectedAt: timestamppb.New(testTime)}}
	if err := <-publish([]*pulsesyncv1.Alert{a}, nil, nil); err != nil {
		t.Fatal(err)
	}
	var got pulsesyncv1.Alert
	if err := proto.Unmarshal(records[0].Value, &got); err != nil || !key.Verify(&got) {
		t.Errorf("published alert %v doesn't verify (%v)", &got, err)
	}
	if a.GetMac() != nil {
		t.Error("publish signed the caller's alert, not a copy")
	}
}

func TestCloserWaitsForAPendingPublish(t *testing.T) {
	cs := []closing{{key: conditionKey("sim-pat-00001", spo2Critical), alertID: "aa", at: testTime}}
	published := 0
	result := make(chan error, 1)
	c, closed := newTestCloser(cs, func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
		published++
		return result
	})
	c.take = func(context.Context, int64, time.Duration) ([]closing, error) { return cs, nil }
	for i := range 3 {
		// Reported as late once, then waited for quietly.
		_, err := c.closeDue(t.Context())
		if err == nil || errors.Is(err, errPending) != (i > 0) {
			t.Fatalf("closeDue() #%d = %v before Kafka answered, want a lateness error, then errPending", i+1, err)
		}
	}
	if published != 1 || len(*closed) != 0 {
		t.Fatalf("published %d times and removed %v while Kafka was slow, want one publish and nothing removed", published, *closed)
	}
	result <- nil
	if n, err := c.closeDue(t.Context()); err != nil || n != 1 {
		t.Fatalf("closeDue() = %d, %v once Kafka answered; want the condition closed", n, err)
	}
	if published != 1 || len(*closed) != 1 {
		t.Errorf("published %d times and removed %v, want the pending publish's condition removed", published, *closed)
	}
}

func TestProcessPublishesReopenedConditionsClearsApart(t *testing.T) {
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		return []bool{true}, 0, nil
	})
	c.rules = testRules([]Rule{spo2Critical}, nil)
	c.rules.claim = func(context.Context, []claim, claimPolicy) ([]granted, error) {
		return []granted{{ok: true, closed: "aa", at: testTime}}, nil
	}
	c.markSent = func(context.Context, []claim) error { return nil }
	clears := make(chan []*pulsesyncv1.AlertCleared, 1)
	c.publish = func(alerts []*pulsesyncv1.Alert, cleared []*pulsesyncv1.AlertCleared, _ []*pulsesyncv1.DeviceStatus) <-chan error {
		if len(alerts) > 0 && len(cleared) > 0 {
			t.Error("the alert and the clear were published together")
		}
		if len(cleared) > 0 {
			clears <- cleared
			return make(chan error) // the clears topic never answers
		}
		done := make(chan error, 1)
		done <- nil
		return done
	}
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1)}, testTime) {
		t.Fatal("process() = false")
	}
	if got := <-clears; len(got) != 1 || got[0].GetAlertId() != "aa" {
		t.Errorf("published clears %v, want aa's", got)
	}
	if testutil.ToFloat64(c.m.alerts.WithLabelValues("spo2", "critical")) != 1 {
		t.Error("the alert wasn't published while its clear was stuck")
	}
}

func TestCloserReportsAStuckPublishOnce(t *testing.T) {
	cs := []closing{{key: conditionKey("sim-pat-00001", spo2Critical), alertID: "aa", at: testTime}}
	published := 0
	c, closed := newTestCloser(cs, func([]*pulsesyncv1.Alert, []*pulsesyncv1.AlertCleared, []*pulsesyncv1.DeviceStatus) <-chan error {
		published++
		return make(chan error) // Kafka never answers
	})
	c.stepTimeout = 10 * time.Millisecond
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		c.run(ctx, 10*time.Millisecond)
		close(stopped)
	}()
	time.Sleep(200 * time.Millisecond) // several ticks
	cancel()
	<-stopped
	if n := testutil.ToFloat64(c.m.closeErrors); n != 1 || published != 1 || len(*closed) != 0 {
		t.Errorf("counted %v close errors over %d publishes, removing %v; want the one stuck publish counted once", n, published, *closed)
	}
}

func TestProcessReportsAStuckClearOnce(t *testing.T) {
	c := newTestConsumer(func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]bool, int64, error) {
		return []bool{true}, 0, nil
	})
	c.stepTimeout = 10 * time.Millisecond
	c.rules = testRules([]Rule{spo2Critical}, nil)
	c.rules.claim = func(context.Context, []claim, claimPolicy) ([]granted, error) {
		return []granted{{ok: true, closed: "aa", at: testTime}}, nil
	}
	c.markSent = func(context.Context, []claim) error { return nil }
	c.publish = func(alerts []*pulsesyncv1.Alert, _ []*pulsesyncv1.AlertCleared, _ []*pulsesyncv1.DeviceStatus) <-chan error {
		done := make(chan error, 1)
		if len(alerts) > 0 {
			done <- nil
		}
		return done // the clears never answer
	}
	if !c.process(t.Context(), []*pulsesyncv1.TelemetryFrame{critical(1)}, testTime) {
		t.Fatal("process() = false")
	}
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(c.m.closeErrors) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if n := testutil.ToFloat64(c.m.closeErrors); n != 1 {
		t.Errorf("counted %v close errors for the stuck clear, want 1", n)
	}
}

// TestCloserCountsRedisRejections checks a reply retrying won't get past is
// counted apart when closing conditions fails on it (#84).
func TestCloserCountsRedisRejections(t *testing.T) {
	c, _ := newTestCloser(nil, nil)
	c.take = func(context.Context, int64, time.Duration) ([]closing, error) {
		return nil, fmt.Errorf("window: %w", replyError("WRONGTYPE Operation against a key holding the wrong kind of value"))
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go c.run(ctx, time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for testutil.ToFloat64(c.m.redisRejected.WithLabelValues(replyWrongType)) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if testutil.ToFloat64(c.m.redisRejected.WithLabelValues(replyWrongType)) == 0 || testutil.ToFloat64(c.m.closeErrors) == 0 {
		t.Error("a WRONGTYPE reply while closing wasn't counted in workers_redis_rejected_total and the close errors")
	}
}
