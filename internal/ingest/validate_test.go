package ingest

import (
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
