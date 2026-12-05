package alertsig

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

var testKey = NewKey(config.Secret(strings.Repeat("k", 32)))

func testAlert() *pulsesyncv1.Alert {
	at := time.Date(2026, 12, 4, 12, 0, 0, 123456789, time.UTC)
	return &pulsesyncv1.Alert{
		AlertId: "0123456789abcdef0123456789abcdef", PatientId: "sim-pat-00001",
		Metric: pulsesyncv1.Metric_METRIC_HEART_RATE, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL,
		Value: 131.5, Threshold: 130, Window: durationpb.New(30 * time.Second),
		Hops: &pulsesyncv1.HopTimestamps{SentAt: timestamppb.New(at.Add(-time.Second)), DetectedAt: timestamppb.New(at)},
	}
}

func TestSignedAlertVerifies(t *testing.T) {
	a := testAlert()
	testKey.Sign(a)
	if len(a.GetMac()) != 32 || !testKey.Verify(a) {
		t.Fatalf("a signed alert doesn't verify: mac %x", a.GetMac())
	}
	// Through Kafka and back.
	b, err := proto.Marshal(a)
	if err != nil {
		t.Fatal(err)
	}
	var got pulsesyncv1.Alert
	if err := proto.Unmarshal(b, &got); err != nil || !testKey.Verify(&got) {
		t.Errorf("a signed alert doesn't verify after a round trip: %v", err)
	}
	// Hops persist doesn't store may change, e.g. the alert service's.
	a.Hops.DispatchedAt = timestamppb.Now()
	if !testKey.Verify(a) {
		t.Error("setting dispatched_at broke the signature")
	}
}

func TestVerifyRejects(t *testing.T) {
	for name, modify := range map[string]func(*pulsesyncv1.Alert){
		"unsigned":          func(a *pulsesyncv1.Alert) { a.Mac = nil },
		"another key":       func(a *pulsesyncv1.Alert) { NewKey(config.Secret(strings.Repeat("o", 32))).Sign(a) },
		"alert ID":          func(a *pulsesyncv1.Alert) { a.AlertId = "f" + a.AlertId[1:] },
		"patient":           func(a *pulsesyncv1.Alert) { a.PatientId = "sim-pat-00002" },
		"ID boundary":       func(a *pulsesyncv1.Alert) { a.AlertId, a.PatientId = a.AlertId+"s", "im-pat-00001" },
		"metric":            func(a *pulsesyncv1.Alert) { a.Metric = pulsesyncv1.Metric_METRIC_SPO2 },
		"severity":          func(a *pulsesyncv1.Alert) { a.Severity = pulsesyncv1.Severity_SEVERITY_WARNING },
		"value":             func(a *pulsesyncv1.Alert) { a.Value = 131.6 },
		"threshold":         func(a *pulsesyncv1.Alert) { a.Threshold = 140 },
		"window":            func(a *pulsesyncv1.Alert) { a.Window = durationpb.New(60 * time.Second) },
		"window nanos":      func(a *pulsesyncv1.Alert) { a.Window.Nanos = 1 },
		"sent_at":           func(a *pulsesyncv1.Alert) { a.Hops.SentAt.Seconds-- },
		"sent_at nanos":     func(a *pulsesyncv1.Alert) { a.Hops.SentAt.Nanos++ },
		"detected_at":       func(a *pulsesyncv1.Alert) { a.Hops.DetectedAt.Seconds++ },
		"detected_at nanos": func(a *pulsesyncv1.Alert) { a.Hops.DetectedAt.Nanos++ },
		"truncated mac":     func(a *pulsesyncv1.Alert) { a.Mac = a.Mac[:16] },
	} {
		t.Run(name, func(t *testing.T) {
			a := testAlert()
			testKey.Sign(a)
			modify(a)
			if testKey.Verify(a) {
				t.Error("verified")
			}
		})
	}
}

func TestNoKeySignsNothing(t *testing.T) {
	k := NewKey(nil)
	a := testAlert()
	k.Sign(a)
	if k != nil || a.GetMac() != nil || k.Verify(a) {
		t.Errorf("with no key: key %v, mac %x, verified %v; want nothing signed or verified", k, a.GetMac(), k.Verify(a))
	}
}
