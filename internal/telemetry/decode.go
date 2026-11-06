package telemetry

import (
	"time"

	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// Reasons a record on the telemetry topic is skipped by its consumers, besides
// Validate's.
const (
	ReasonMalformed          = "malformed"
	ReasonMissingIngestedAt  = "missing_ingested_at"
	ReasonIngestedAtOutRange = "ingested_at_out_of_range"
)

// Decode decodes and validates a record from the telemetry topic, or returns
// why it can't be used. Anything that can produce to the topic is checked, not
// only ingest. Frames get ingest's checks (Validate), with sent_at judged
// against the frame's ingested_at rather than now, since a backlog can be
// consumed days later. ingested_at itself must not be more than maxSkew in the
// future or more than maxAge in the past.
func Decode(value []byte, now time.Time, maxSkew, maxAge time.Duration) (*pulsesyncv1.TelemetryFrame, string) {
	var f pulsesyncv1.TelemetryFrame
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, &f); err != nil {
		return nil, ReasonMalformed
	}
	if f.GetIngestedAt().CheckValid() != nil {
		return nil, ReasonMissingIngestedAt
	}
	ingestedAt := f.GetIngestedAt().AsTime()
	if ingestedAt.After(now.Add(maxSkew)) || ingestedAt.Before(now.Add(-maxAge)) {
		return nil, ReasonIngestedAtOutRange
	}
	if reason := Validate(&f, ingestedAt, maxSkew); reason != "" {
		return nil, reason
	}
	return &f, ""
}
