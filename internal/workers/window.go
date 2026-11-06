package workers

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// Metric names a vital in window keys.
type Metric string

// The vitals a frame can carry.
const (
	HeartRate   Metric = "heart_rate"
	SpO2        Metric = "spo2"
	Temperature Metric = "temperature"
)

// maxRate is the most readings per second one window is sized for: several
// devices per patient at up to 10 Hz. A window keeps at most its length times
// this many readings, so no stream of records can grow one without bound.
const maxRate = 20

// Sample is one reading in a window.
type Sample struct {
	DeviceID string
	Seq      uint32
	SentAt   time.Time
	// At is when the reading arrived: the frame's ingested_at, or the worker's
	// clock when it wrote the reading if that was earlier. Windows are ordered
	// and trimmed by At.
	At    time.Time
	Value float64
}

// Windows keeps each patient's recent readings in Redis, one sorted set per
// patient and metric, scored by arrival time in microseconds. The state lives
// only in Redis, so any worker can take over any partition.
//
// Readings are ordered by ingested_at, ingest's clock, not by the device's
// sent_at: a device clock that's minutes off (sent_at is allowed 5 minutes of
// skew) would otherwise trim the patient's real readings or never be trimmed
// itself. ingested_at is capped at the worker's clock, so a record claiming to
// arrive in the future can't push a window ahead and trim current readings.
//
// A member is "device_id|seq|sent_at_ns|value". A frame consumed twice (after
// a restart or rebalance) writes the same members again, which changes
// nothing, so a window holds each frame once. sent_at is part of a frame's
// identity, as in storage (#8), because a device's seq restarts at 1 when the
// simulator restarts. IDs are validated (telemetry.Validate) and can't contain
// "|", "{" or "}".
type Windows struct {
	rdb redis.Cmdable
	// length is how far back a window reaches. Each write trims readings
	// that arrived more than length before the one written.
	length time.Duration
	// maxReadings caps each window, keeping the newest.
	maxReadings int64
}

// NewWindows returns windows of the given length stored in rdb.
func NewWindows(rdb redis.Cmdable, length time.Duration) *Windows {
	return &Windows{rdb: rdb, length: length, maxReadings: int64(math.Ceil(length.Seconds() * maxRate))}
}

// key returns a window's key. The patient ID is a hash tag, so all of a
// patient's windows map to the same Redis Cluster slot.
func key(patientID string, m Metric) string {
	return "window:{" + patientID + "}:" + string(m)
}

type reading struct {
	metric Metric
	value  float64
}

// readings returns the vitals a frame carries.
func readings(f *pulsesyncv1.TelemetryFrame) []reading {
	var r []reading
	if f.HeartRateBpm != nil {
		r = append(r, reading{HeartRate, f.GetHeartRateBpm()})
	}
	if f.Spo2Percent != nil {
		r = append(r, reading{SpO2, f.GetSpo2Percent()})
	}
	if f.TemperatureCelsius != nil {
		r = append(r, reading{Temperature, f.GetTemperatureCelsius()})
	}
	return r
}

func member(f *pulsesyncv1.TelemetryFrame, v float64) string {
	return f.GetDeviceId() + "|" + strconv.FormatUint(uint64(f.GetSeq()), 10) + "|" +
		strconv.FormatInt(f.GetSentAt().AsTime().UnixNano(), 10) + "|" + strconv.FormatFloat(v, 'g', -1, 64)
}

func parseMember(s string) (Sample, error) {
	parts := strings.Split(s, "|")
	if len(parts) != 4 {
		return Sample{}, errors.New("window: malformed member")
	}
	seq, err := strconv.ParseUint(parts[1], 10, 32)
	if err != nil {
		return Sample{}, errors.New("window: malformed member seq")
	}
	ns, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil {
		return Sample{}, errors.New("window: malformed member sent_at")
	}
	v, err := strconv.ParseFloat(parts[3], 64)
	if err != nil {
		return Sample{}, errors.New("window: malformed member value")
	}
	return Sample{DeviceID: parts[0], Seq: uint32(seq), SentAt: time.Unix(0, ns).UTC(), Value: v}, nil
}

// arrival returns when f arrived: its ingested_at, but never later than now.
func arrival(f *pulsesyncv1.TelemetryFrame, now time.Time) time.Time {
	if at := f.GetIngestedAt().AsTime(); at.Before(now) {
		return at
	}
	return now
}

func score(t time.Time) float64 { return float64(t.UnixMicro()) }

// formatScore formats t's score for a range bound.
func formatScore(t time.Time) string { return strconv.FormatInt(t.UnixMicro(), 10) }

// Add writes every reading of each frame to its patient's windows, in one
// pipeline. Each write also trims readings that arrived more than the window
// length before it, keeps at most maxReadings (capTrimmed counts readings
// dropped by that cap: a patient sending faster than maxRate per vital has a
// window shorter than its length), and sets the key to expire
// after twice the window length without a write, so a patient who stops
// sending leaves nothing behind but a short outage doesn't empty the windows.
// now is the worker's clock. All of it is safe to repeat, so after an error
// the whole batch can be retried.
//
// Add also reports, for each frame, whether any of its readings was new to
// Redis. That's for metrics only: false doesn't prove the frame was handled
// before. An earlier attempt whose reply was lost (go-redis retries a
// pipeline after a read error, and write retries after a timeout) or a crash
// after the write also make a first delivery look like a redelivery. A frame
// with no readings is reported as new.
func (w *Windows) Add(ctx context.Context, frames []*pulsesyncv1.TelemetryFrame, now time.Time) (isNew []bool, capTrimmed int64, err error) {
	type write struct {
		frame int
		zadd  *redis.IntCmd
		cap   *redis.IntCmd
	}
	var writes []write
	isNew = make([]bool, len(frames))
	pipe := w.rdb.Pipeline()
	for i, f := range frames {
		rs := readings(f)
		if len(rs) == 0 {
			isNew[i] = true
			continue
		}
		at := arrival(f, now)
		for _, r := range rs {
			k := key(f.GetPatientId(), r.metric)
			zadd := pipe.ZAdd(ctx, k, redis.Z{Score: score(at), Member: member(f, r.value)})
			pipe.ZRemRangeByScore(ctx, k, "-inf", "("+formatScore(at.Add(-w.length)))
			writes = append(writes, write{i, zadd, pipe.ZRemRangeByRank(ctx, k, 0, -(w.maxReadings + 1))})
			pipe.PExpire(ctx, k, 2*w.length)
		}
	}
	if len(writes) == 0 {
		return isNew, 0, nil
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, 0, fmt.Errorf("window: %w", err)
	}
	for _, wr := range writes {
		if wr.zadd.Val() > 0 {
			isNew[wr.frame] = true
		}
		capTrimmed += wr.cap.Val()
	}
	return isNew, capTrimmed, nil
}

// Read returns a patient's readings of m that arrived from from to to,
// inclusive, oldest first: at most maxReadings, the newest if there are more
// (writes aren't atomic, so a window can briefly exceed its cap). A window
// holds the window length before its newest reading, unless the cap trimmed
// it shorter, plus a late frame's reading until a newer write trims it, so
// bound the read by time rather than taking the whole window.
func (w *Windows) Read(ctx context.Context, patientID string, m Metric, from, to time.Time) ([]Sample, error) {
	zs, err := w.rdb.ZRevRangeByScoreWithScores(ctx, key(patientID, m), &redis.ZRangeBy{
		Min:   formatScore(from),
		Max:   formatScore(to),
		Count: w.maxReadings,
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("window: %w", err)
	}
	samples := make([]Sample, 0, len(zs))
	for _, z := range slices.Backward(zs) {
		s, ok := z.Member.(string)
		if !ok {
			return nil, errors.New("window: malformed member")
		}
		sample, err := parseMember(s)
		if err != nil {
			return nil, err
		}
		sample.At = time.UnixMicro(int64(z.Score)).UTC()
		samples = append(samples, sample)
	}
	return samples, nil
}
