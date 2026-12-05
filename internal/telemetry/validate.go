// Package telemetry holds the rules for a valid TelemetryFrame, shared by
// ingest, which rejects invalid frames, and the topic's consumers, which
// can't assume every record on the topic came through ingest.
package telemetry

import (
	"math"
	"time"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// Reasons a frame is invalid. They are returned to clients and used as metric
// labels, so they are a fixed set and never include the frame's contents.
const (
	ReasonDeviceID      = "invalid_device_id"
	ReasonPatientID     = "invalid_patient_id"
	ReasonMissingSentAt = "missing_sent_at"
	ReasonInvalidSentAt = "invalid_sent_at"
	ReasonSentAtSkew    = "sent_at_skew"
	ReasonHeartRate     = "invalid_heart_rate"
	ReasonSpO2          = "invalid_spo2"
	ReasonTemperature   = "invalid_temperature"
)

// MaxIDLen bounds device and patient IDs. The simulator's are 13 characters
// (sim-dev-00001).
const MaxIDLen = 64

// Plausible ranges for each vital. They reject sensor garbage and unit
// mistakes (e.g. Fahrenheit), not abnormal readings: a heart rate of 0 is a
// real and critical reading.
var (
	heartRateRange   = [2]float64{0, 350}
	spo2Range        = [2]float64{0, 100}
	temperatureRange = [2]float64{10, 50}
)

// Validate checks a decoded frame and returns a rejection reason, or "" if
// the frame is valid. sent_at may differ from ref by at most maxSkew, because
// the telemetry hypertable is partitioned on sent_at: ingest passes its own
// clock, and consumers pass the frame's ingested_at, so a frame replayed
// days later is still judged against the time it arrived.
func Validate(f *pulsesyncv1.TelemetryFrame, ref time.Time, maxSkew time.Duration) string {
	switch {
	case !ValidID(f.GetDeviceId()):
		return ReasonDeviceID
	case !ValidID(f.GetPatientId()):
		return ReasonPatientID
	case f.GetSentAt() == nil:
		return ReasonMissingSentAt
	case f.GetSentAt().CheckValid() != nil:
		return ReasonInvalidSentAt
	}
	if skew := f.GetSentAt().AsTime().Sub(ref); skew > maxSkew || skew < -maxSkew {
		return ReasonSentAtSkew
	}
	switch {
	case f.HeartRateBpm != nil && !inRange(f.GetHeartRateBpm(), heartRateRange):
		return ReasonHeartRate
	case f.Spo2Percent != nil && !inRange(f.GetSpo2Percent(), spo2Range):
		return ReasonSpO2
	case f.TemperatureCelsius != nil && !inRange(f.GetTemperatureCelsius(), temperatureRange):
		return ReasonTemperature
	}
	return ""
}

// ValidID allows 1 to MaxIDLen characters from [A-Za-z0-9._-], starting with
// a letter or digit (so never "." or ".."), so IDs are safe as Kafka keys, in
// logs and in URL paths.
func ValidID(id string) bool {
	if id == "" || len(id) > MaxIDLen {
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
