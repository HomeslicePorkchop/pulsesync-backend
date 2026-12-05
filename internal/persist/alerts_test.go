package persist

import (
	"math"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

func alert() *pulsesyncv1.Alert {
	return &pulsesyncv1.Alert{
		AlertId:   "0123456789abcdef0123456789abcdef",
		PatientId: "sim-pat-00001",
		Metric:    pulsesyncv1.Metric_METRIC_HEART_RATE,
		Value:     131.5,
		Threshold: 130,
		Severity:  pulsesyncv1.Severity_SEVERITY_CRITICAL,
		Window:    durationpb.New(30 * time.Second),
		Hops: &pulsesyncv1.HopTimestamps{
			SentAt:     timestamppb.New(testTime.Add(-2 * time.Second)),
			DetectedAt: timestamppb.New(testTime.Add(-time.Second)),
		},
	}
}

func withAlert(modify func(*pulsesyncv1.Alert)) []byte {
	a := alert()
	modify(a)
	b, err := proto.Marshal(a)
	if err != nil {
		panic(err)
	}
	return b
}

func TestAlertBatchAddKeepsEveryColumn(t *testing.T) {
	b := alertBatch{maxSkew: testSkew}
	if reason := b.add(withAlert(func(*pulsesyncv1.Alert) {}), testTime); reason != "" {
		t.Fatalf("a valid alert was rejected: %s", reason)
	}
	if b.len() != 1 || b.alertID[0] != "0123456789abcdef0123456789abcdef" || b.patientID[0] != "sim-pat-00001" ||
		b.metric[0] != "HEART_RATE" || b.severity[0] != "CRITICAL" || b.value[0] != 131.5 || b.threshold[0] != 130 ||
		b.windowSeconds[0] != 30 || !b.sentAt[0].Equal(testTime.Add(-2*time.Second)) || !b.detectedAt[0].Equal(testTime.Add(-time.Second)) {
		t.Errorf("columns don't match the alert: %+v", b)
	}
}

func TestAlertBatchAddAcceptsEveryKindTheWorkersRaise(t *testing.T) {
	for name, a := range map[string][]byte{
		// A device-connection alert: an instant rule, its frame sent long
		// before it was detected.
		"disconnect": withAlert(func(a *pulsesyncv1.Alert) {
			a.Metric, a.Severity, a.Window = pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION, pulsesyncv1.Severity_SEVERITY_WARNING, nil
			a.Hops.SentAt = timestamppb.New(testTime.Add(-6 * time.Hour))
		}),
		"spo2":        withAlert(func(a *pulsesyncv1.Alert) { a.Metric = pulsesyncv1.Metric_METRIC_SPO2 }),
		"temperature": withAlert(func(a *pulsesyncv1.Alert) { a.Metric = pulsesyncv1.Metric_METRIC_TEMPERATURE }),
		// Stored from a backlog weeks later.
		"backlog": withAlert(func(a *pulsesyncv1.Alert) {
			a.Hops.SentAt = timestamppb.New(testTime.Add(-20 * 24 * time.Hour))
			a.Hops.DetectedAt = a.Hops.SentAt
		}),
		// A device's clock ahead of ingest's, and the workers' behind it:
		// sent after it was detected.
		"fast clock": withAlert(func(a *pulsesyncv1.Alert) {
			a.Hops.SentAt, a.Hops.DetectedAt = timestamppb.New(testTime.Add(testSkew)), timestamppb.New(testTime.Add(-testSkew))
		}),
	} {
		t.Run(name, func(t *testing.T) {
			b := alertBatch{maxSkew: testSkew}
			if reason := b.add(a, testTime); reason != "" || b.len() != 1 {
				t.Errorf("add() = %q, want the alert stored", reason)
			}
		})
	}
	b := alertBatch{maxSkew: testSkew}
	if b.add(withAlert(func(a *pulsesyncv1.Alert) { a.Window = nil }), testTime); b.windowSeconds[0] != 0 {
		t.Errorf("window_seconds = %d for an instant rule, want 0", b.windowSeconds[0])
	}
}

func TestAlertBatchAddRejectsUnstorableRecords(t *testing.T) {
	tests := map[string]struct {
		value []byte
		want  string
	}{
		"not protobuf":       {[]byte{0xff, 0xff, 0xff}, reasonAlertMalformed},
		"no ID":              {withAlert(func(a *pulsesyncv1.Alert) { a.AlertId = "" }), reasonAlertID},
		"ID not hex":         {withAlert(func(a *pulsesyncv1.Alert) { a.AlertId = strings.Repeat("Z", 32) }), reasonAlertID},
		"no patient":         {withAlert(func(a *pulsesyncv1.Alert) { a.PatientId = "" }), reasonAlertPatientID},
		"patient with NUL":   {withAlert(func(a *pulsesyncv1.Alert) { a.PatientId = "pat\x00" }), reasonAlertPatientID},
		"huge patient":       {withAlert(func(a *pulsesyncv1.Alert) { a.PatientId = strings.Repeat("p", 3000) }), reasonAlertPatientID},
		"no metric":          {withAlert(func(a *pulsesyncv1.Alert) { a.Metric = pulsesyncv1.Metric_METRIC_UNSPECIFIED }), reasonAlertRule},
		"unknown metric":     {withAlert(func(a *pulsesyncv1.Alert) { a.Metric = 99 }), reasonAlertRule},
		"no severity":        {withAlert(func(a *pulsesyncv1.Alert) { a.Severity = pulsesyncv1.Severity_SEVERITY_UNSPECIFIED }), reasonAlertRule},
		"negative window":    {withAlert(func(a *pulsesyncv1.Alert) { a.Window = durationpb.New(-time.Second) }), reasonAlertRule},
		"fractional window":  {withAlert(func(a *pulsesyncv1.Alert) { a.Window = durationpb.New(1500 * time.Millisecond) }), reasonAlertRule},
		"huge window":        {withAlert(func(a *pulsesyncv1.Alert) { a.Window = durationpb.New(48 * time.Hour) }), reasonAlertRule},
		"NaN value":          {withAlert(func(a *pulsesyncv1.Alert) { a.Value = math.NaN() }), reasonAlertValue},
		"infinite threshold": {withAlert(func(a *pulsesyncv1.Alert) { a.Threshold = math.Inf(1) }), reasonAlertValue},
		"no hops":            {withAlert(func(a *pulsesyncv1.Alert) { a.Hops = nil }), reasonAlertSentAt},
		"sent in the future": {withAlert(func(a *pulsesyncv1.Alert) { a.Hops.SentAt = timestamppb.New(testTime.Add(time.Hour)) }), reasonAlertSentAt},
		"sent before retention": {withAlert(func(a *pulsesyncv1.Alert) {
			a.Hops.SentAt = timestamppb.New(testTime.Add(-31 * 24 * time.Hour))
		}), reasonAlertSentAt},
		"no detected_at": {withAlert(func(a *pulsesyncv1.Alert) { a.Hops.DetectedAt = nil }), reasonAlertDetectedAt},
		"detected before it was sent": {withAlert(func(a *pulsesyncv1.Alert) {
			a.Hops.DetectedAt = timestamppb.New(a.GetHops().GetSentAt().AsTime().Add(-2*testSkew - time.Millisecond))
		}), reasonAlertDetectedAt},
		"detected in the future": {withAlert(func(a *pulsesyncv1.Alert) {
			a.Hops.DetectedAt = timestamppb.New(testTime.Add(time.Hour))
		}), reasonAlertDetectedAt},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			b := alertBatch{maxSkew: testSkew}
			if got := b.add(tt.value, testTime); got != tt.want || b.len() != 0 {
				t.Errorf("add() = %q with %d rows, want %q and none", got, b.len(), tt.want)
			}
		})
	}
}

func TestAlertBatchAddStoresOnlySignedAlerts(t *testing.T) {
	key := alertsig.NewKey(config.Secret(strings.Repeat("k", 32)))
	other := alertsig.NewKey(config.Secret(strings.Repeat("o", 32)))
	for name, tt := range map[string]struct {
		value []byte
		want  string
	}{
		"signed":                  {withAlert(key.Sign), ""},
		"unsigned":                {withAlert(func(*pulsesyncv1.Alert) {}), reasonAlertSignature},
		"signed with another key": {withAlert(other.Sign), reasonAlertSignature},
		"changed after signing": {withAlert(func(a *pulsesyncv1.Alert) {
			key.Sign(a)
			a.PatientId = "sim-pat-00002"
		}), reasonAlertSignature},
		// Checked before anything else: an unsigned record's content is
		// never looked at.
		"unsigned and invalid": {withAlert(func(a *pulsesyncv1.Alert) { a.AlertId = "" }), reasonAlertSignature},
	} {
		t.Run(name, func(t *testing.T) {
			b := alertBatch{maxSkew: testSkew, key: key}
			if got := b.add(tt.value, testTime); got != tt.want {
				t.Errorf("add() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestAlertBatchRowKeepsOneRow(t *testing.T) {
	key := alertsig.NewKey(config.Secret(strings.Repeat("k", 32)))
	b := alertBatch{maxSkew: testSkew, key: key}
	for _, id := range []string{strings.Repeat("a", 32), strings.Repeat("b", 32)} {
		if reason := b.add(withAlert(func(a *pulsesyncv1.Alert) { a.AlertId = id; key.Sign(a) }), testTime); reason != "" {
			t.Fatal(reason)
		}
	}
	r := b.row(1)
	if r.len() != 1 || r.alertID[0] != strings.Repeat("b", 32) || r.maxSkew != testSkew || r.key == nil || len(r.detectedAt) != 1 {
		t.Errorf("row(1) = %+v, want only the second alert", r)
	}
}
