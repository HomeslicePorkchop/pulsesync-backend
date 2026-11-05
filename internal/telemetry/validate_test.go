package telemetry

import (
	"math"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

var testNow = time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)

// validFrame returns a frame that passes validation at testNow.
func validFrame() *pulsesyncv1.TelemetryFrame {
	return &pulsesyncv1.TelemetryFrame{
		DeviceId:           "sim-dev-00001",
		PatientId:          "sim-pat-00001",
		Seq:                1,
		HeartRateBpm:       proto.Float64(72),
		Spo2Percent:        proto.Float64(98),
		TemperatureCelsius: proto.Float64(36.8),
		SentAt:             timestamppb.New(testNow.Add(-time.Second)),
	}
}

func TestValidate(t *testing.T) {
	tests := []struct {
		name   string
		modify func(f *pulsesyncv1.TelemetryFrame)
		want   string
	}{
		{"valid", func(*pulsesyncv1.TelemetryFrame) {}, ""},
		{"no vitals", func(f *pulsesyncv1.TelemetryFrame) {
			f.HeartRateBpm, f.Spo2Percent, f.TemperatureCelsius = nil, nil, nil
		}, ""},
		{"zero heart rate is a real reading", func(f *pulsesyncv1.TelemetryFrame) { f.HeartRateBpm = proto.Float64(0) }, ""},
		{"critical SpO2 from the simulator", func(f *pulsesyncv1.TelemetryFrame) { f.Spo2Percent = proto.Float64(82) }, ""},
		{"skew at the limit", func(f *pulsesyncv1.TelemetryFrame) { f.SentAt = timestamppb.New(testNow.Add(5 * time.Minute)) }, ""},
		{"max-length ID", func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = strings.Repeat("a", MaxIDLen) }, ""},

		{"missing device", func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = "" }, ReasonDeviceID},
		{"long device", func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = strings.Repeat("a", MaxIDLen+1) }, ReasonDeviceID},
		{"device is a dot-segment", func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = ".." }, ReasonDeviceID},
		{"device starting with a hyphen", func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = "-dev" }, ReasonDeviceID},
		{"device with a space", func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = "sim dev" }, ReasonDeviceID},
		{"device with a newline", func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = "sim\ndev" }, ReasonDeviceID},
		{"missing patient", func(f *pulsesyncv1.TelemetryFrame) { f.PatientId = "" }, ReasonPatientID},
		{"patient with non-ASCII", func(f *pulsesyncv1.TelemetryFrame) { f.PatientId = "pät" }, ReasonPatientID},
		{"missing sent_at", func(f *pulsesyncv1.TelemetryFrame) { f.SentAt = nil }, ReasonMissingSentAt},
		{"invalid sent_at", func(f *pulsesyncv1.TelemetryFrame) { f.SentAt = &timestamppb.Timestamp{Nanos: -1} }, ReasonInvalidSentAt},
		{"sent_at ahead", func(f *pulsesyncv1.TelemetryFrame) {
			f.SentAt = timestamppb.New(testNow.Add(5*time.Minute + time.Nanosecond))
		}, ReasonSentAtSkew},
		{"sent_at behind", func(f *pulsesyncv1.TelemetryFrame) { f.SentAt = timestamppb.New(testNow.Add(-time.Hour)) }, ReasonSentAtSkew},
		{"negative heart rate", func(f *pulsesyncv1.TelemetryFrame) { f.HeartRateBpm = proto.Float64(-1) }, ReasonHeartRate},
		{"NaN heart rate", func(f *pulsesyncv1.TelemetryFrame) { f.HeartRateBpm = proto.Float64(math.NaN()) }, ReasonHeartRate},
		{"SpO2 over 100", func(f *pulsesyncv1.TelemetryFrame) { f.Spo2Percent = proto.Float64(100.1) }, ReasonSpO2},
		{"infinite SpO2", func(f *pulsesyncv1.TelemetryFrame) { f.Spo2Percent = proto.Float64(math.Inf(1)) }, ReasonSpO2},
		{"Fahrenheit temperature", func(f *pulsesyncv1.TelemetryFrame) { f.TemperatureCelsius = proto.Float64(98.6) }, ReasonTemperature},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := validFrame()
			tt.modify(f)
			if got := Validate(f, testNow, 5*time.Minute); got != tt.want {
				t.Errorf("Validate() = %q, want %q", got, tt.want)
			}
		})
	}
}
