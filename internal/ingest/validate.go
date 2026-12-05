package ingest

import (
	"time"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

// Rejection reasons. They are returned to the client and used as a metric
// label, so they are a fixed set and never include the frame's contents. The
// frame's own rules live in internal/telemetry, shared with the consumers.
const (
	reasonNotFromGateway  = "not_from_gateway"
	reasonMethod          = "method_not_allowed"
	reasonMediaType       = "unsupported_media_type"
	reasonTooLarge        = "too_large"
	reasonMalformed       = "malformed"
	reasonDeviceID        = telemetry.ReasonDeviceID
	reasonPatientID       = telemetry.ReasonPatientID
	reasonMissingSentAt   = telemetry.ReasonMissingSentAt
	reasonInvalidSentAt   = telemetry.ReasonInvalidSentAt
	reasonSentAtSkew      = telemetry.ReasonSentAtSkew
	reasonHeartRate       = telemetry.ReasonHeartRate
	reasonSpO2            = telemetry.ReasonSpO2
	reasonTemperature     = telemetry.ReasonTemperature
	reasonUnknownDevice   = "unknown_device"
	reasonPatientMismatch = "patient_mismatch"
	reasonRegistryStale   = "registry_stale"
)

// validate checks a frame against ingest's clock now.
func validate(f *pulsesyncv1.TelemetryFrame, now time.Time, maxSkew time.Duration) string {
	return telemetry.Validate(f, now, maxSkew)
}
