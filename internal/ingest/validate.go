package ingest

import (
	"math"
	"time"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// Rejection reasons. They are returned to the client and used as a metric
// label, so they are a fixed set and never include the frame's contents.
const (
	reasonMethod          = "method_not_allowed"
	reasonMediaType       = "unsupported_media_type"
	reasonTooLarge        = "too_large"
	reasonMalformed       = "malformed"
	reasonDeviceID        = "invalid_device_id"
	reasonPatientID       = "invalid_patient_id"
	reasonMissingSentAt   = "missing_sent_at"
	reasonInvalidSentAt   = "invalid_sent_at"
	reasonSentAtSkew      = "sent_at_skew"
	reasonHeartRate       = "invalid_heart_rate"
	reasonSpO2            = "invalid_spo2"
	reasonTemperature     = "invalid_temperature"
	reasonUnknownDevice   = "unknown_device"
	reasonPatientMismatch = "patient_mismatch"
)

// maxIDLen bounds device and patient IDs. The simulator's are 13 characters
// (sim-dev-00001).
const maxIDLen = 64

// Plausible ranges for each vital. They reject sensor garbage and unit
// mistakes (e.g. Fahrenheit), not abnormal readings: a heart rate of 0 is a
// real and critical reading.
var (
	heartRateRange   = [2]float64{0, 350}
	spo2Range        = [2]float64{0, 100}
	temperatureRange = [2]float64{10, 50}
)

// validate checks a decoded frame and returns a rejection reason, or "" if
// the frame is valid. now is the server clock; sent_at may differ from it by
// at most maxSkew, because the telemetry hypertable is partitioned on sent_at.
func validate(f *pulsesyncv1.TelemetryFrame, now time.Time, maxSkew time.Duration) string {
	switch {
	case !validID(f.GetDeviceId()):
		return reasonDeviceID
	case !validID(f.GetPatientId()):
		return reasonPatientID
	case f.GetSentAt() == nil:
		return reasonMissingSentAt
	case f.GetSentAt().CheckValid() != nil:
		return reasonInvalidSentAt
	}
	if skew := f.GetSentAt().AsTime().Sub(now); skew > maxSkew || skew < -maxSkew {
		return reasonSentAtSkew
	}
	switch {
	case f.HeartRateBpm != nil && !inRange(f.GetHeartRateBpm(), heartRateRange):
		return reasonHeartRate
	case f.Spo2Percent != nil && !inRange(f.GetSpo2Percent(), spo2Range):
		return reasonSpO2
	case f.TemperatureCelsius != nil && !inRange(f.GetTemperatureCelsius(), temperatureRange):
		return reasonTemperature
	}
	return ""
}

// validID allows 1 to maxIDLen characters from [A-Za-z0-9._-], starting with
// a letter or digit (so never "." or ".."), so IDs are safe as Kafka keys, in
// logs and in URL paths.
func validID(id string) bool {
	if id == "" || len(id) > maxIDLen {
		return false
	}
	for i := range len(id) {
		c := id[i]
		alnum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !alnum && (i == 0 || (c != '.' && c != '_' && c != '-')) {
			return false
		}
	}
	return true
}

// inRange reports whether v is within r, inclusive. NaN is never in range.
func inRange(v float64, r [2]float64) bool {
	return !math.IsNaN(v) && v >= r[0] && v <= r[1]
}
