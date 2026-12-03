// Package schemas_test checks the generated Go code for the Protobuf schemas.
// It lives here rather than in gen/go because buf generate cleans that
// directory.
package schemas_test

import (
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

func TestTelemetryFrameRoundTrip(t *testing.T) {
	sent := time.Date(2026, 10, 30, 12, 0, 0, 123456789, time.UTC)
	in := &pulsesyncv1.TelemetryFrame{
		DeviceId:    "dev-1",
		PatientId:   "pat-1",
		Seq:         42,
		Spo2Percent: proto.Float64(88.5),
		SentAt:      timestamppb.New(sent),
	}

	out := roundTrip(t, in)
	if !proto.Equal(in, out) {
		t.Fatalf("round trip changed the frame:\n in: %v\nout: %v", in, out)
	}
	if out.HeartRateBpm != nil {
		t.Errorf("HeartRateBpm = %v, want unset", out.GetHeartRateBpm())
	}
	if !out.GetSentAt().AsTime().Equal(sent) {
		t.Errorf("SentAt = %v, want %v (nanosecond precision)", out.GetSentAt().AsTime(), sent)
	}
}

func TestZeroVitalIsDistinctFromUnset(t *testing.T) {
	out := roundTrip(t, &pulsesyncv1.TelemetryFrame{HeartRateBpm: proto.Float64(0)})
	if out.HeartRateBpm == nil {
		t.Fatal("HeartRateBpm of 0 was lost; want it present")
	}
}

func TestAlertRoundTrip(t *testing.T) {
	base := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	in := &pulsesyncv1.Alert{
		AlertId:   "alert-1",
		PatientId: "pat-1",
		Metric:    pulsesyncv1.Metric_METRIC_HEART_RATE,
		Value:     131.5,
		Threshold: 120,
		Severity:  pulsesyncv1.Severity_SEVERITY_CRITICAL,
		Window:    durationpb.New(30 * time.Second),
		Hops: &pulsesyncv1.HopTimestamps{
			SentAt:       timestamppb.New(base),
			IngestedAt:   timestamppb.New(base.Add(5 * time.Millisecond)),
			ConsumedAt:   timestamppb.New(base.Add(12 * time.Millisecond)),
			DetectedAt:   timestamppb.New(base.Add(15 * time.Millisecond)),
			DispatchedAt: timestamppb.New(base.Add(20 * time.Millisecond)),
			ReceivedAt:   timestamppb.New(base.Add(400 * time.Millisecond)),
		},
	}

	if out := roundTrip(t, in); !proto.Equal(in, out) {
		t.Fatalf("round trip changed the alert:\n in: %v\nout: %v", in, out)
	}
}

func TestDeviceStatusRoundTrip(t *testing.T) {
	in := &pulsesyncv1.DeviceStatus{
		DeviceId:   "dev-1",
		LastSeenAt: timestamppb.New(time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)),
		State:      pulsesyncv1.DeviceState_DEVICE_STATE_DISCONNECTED,
		DetectedAt: timestamppb.New(time.Date(2026, 10, 30, 12, 0, 6, 0, time.UTC)),
	}

	if out := roundTrip(t, in); !proto.Equal(in, out) {
		t.Fatalf("round trip changed the status:\n in: %v\nout: %v", in, out)
	}
}

func TestLiveMessagesRoundTrip(t *testing.T) {
	// The live feed sends protojson, which the TypeScript and Dart clients
	// parse with their generated types.
	for _, in := range []proto.Message{
		&pulsesyncv1.LiveRequest{Request: &pulsesyncv1.LiveRequest_Auth{Auth: &pulsesyncv1.LiveAuth{Token: "t"}}},
		&pulsesyncv1.LiveRequest{Request: &pulsesyncv1.LiveRequest_Subscribe{Subscribe: &pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}, Wards: []string{"ICU"}}}},
		&pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_Telemetry{Telemetry: &pulsesyncv1.TelemetryFrame{DeviceId: "dev-1", Seq: 7}}},
		&pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_Subscribed{Subscribed: &pulsesyncv1.LiveSubscribed{PatientIds: []string{"pat-1"}}}},
	} {
		b, err := protojson.Marshal(in)
		if err != nil {
			t.Fatalf("protojson.Marshal: %v", err)
		}
		out := in.ProtoReflect().New().Interface()
		if err := protojson.Unmarshal(b, out); err != nil {
			t.Fatalf("protojson.Unmarshal(%s): %v", b, err)
		}
		if !proto.Equal(in, out) {
			t.Errorf("protojson round trip changed %v to %v", in, out)
		}
	}
}

func roundTrip[M proto.Message](t *testing.T, in M) M {
	t.Helper()
	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	out := in.ProtoReflect().New().Interface().(M)
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	return out
}
