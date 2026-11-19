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
	// conditions is the open conditions' sorted set, conditionsKey; the
	// integration tests use their own, out of the running workers' way.
	conditions string
}

// NewWindows returns windows of the given length stored in rdb.
func NewWindows(rdb redis.Cmdable, length time.Duration) *Windows {
	return &Windows{rdb: rdb, length: length, maxReadings: int64(math.Ceil(length.Seconds() * maxRate)), conditions: conditionsKey}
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
	r, err := w.readMany(ctx, []windowQuery{{patientID, m, from, to}})
	if err != nil {
		return nil, err
	}
	return r[0], nil
}

// readMany runs several reads like Read in one pipeline.
func (w *Windows) readMany(ctx context.Context, queries []windowQuery) ([][]Sample, error) {
	pipe := w.rdb.Pipeline()
	cmds := make([]*redis.ZSliceCmd, len(queries))
	for i, q := range queries {
		cmds[i] = pipe.ZRevRangeByScoreWithScores(ctx, key(q.PatientID, q.Metric), &redis.ZRangeBy{
			Min:   formatScore(q.From),
			Max:   formatScore(q.To),
			Count: w.maxReadings,
		})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("window: %w", err)
	}
	results := make([][]Sample, len(queries))
	for i, cmd := range cmds {
		samples, err := samplesOf(cmd.Val())
		if err != nil {
			return nil, err
		}
		results[i] = samples
	}
	return results, nil
}

// samplesOf parses readings returned newest first, oldest first.
func samplesOf(zs []redis.Z) ([]Sample, error) {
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

// conditionsKey is a sorted set of the open alert conditions' keys, scored
// by when each closes (Redis's clock, ms): its last breach plus clearAfter.
// The closer (see closer.go) closes those past their score. Scripts that
// touch it and a condition key at once need a single Redis, not Redis
// Cluster, where the two can be in different slots (#36).
const conditionsKey = "alert-conditions"

// conditionGrace is how long a condition key outlives its close time. The
// closer needs the key, which holds the alert ID its AlertCleared names;
// the TTL only cleans up after workers that are all down.
const conditionGrace = time.Hour

// claimScript decides one claim atomically. The condition key holds
// "<pending|sent|closing>:<alert_id>:<claimed at, ms>", and conditionsKey its
// close time. A claim is granted, and the key set to "pending:<its
// alert_id>:<now>", if no condition is open, if the open condition's alert is
// still unpublished after takeOver ms (its worker died or shut down before
// Kafka acknowledged it), or if its alert was claimed more than renotify ms
// ago (the condition is still going on, so it alerts again). It's also
// granted, leaving the key as it is, if the key holds the claim's own alert
// ID: the triggering frame redelivered, whose alert must be published again
// in case the first attempt never was. Every claim on an open condition moves
// its close time to clearAfter ms from now, so a condition stays open while
// breaches keep arriving.
//
// A condition is closed once it's past its close time or the closer has it
// ("closing"). A claim granted on a condition past its close time that the
// closer hasn't reached yet returns that condition's alert ID too, for the
// worker to publish its AlertCleared; one the closer has, it leaves to the
// closer. A key with no close time (written before #36) counts as open.
//
// Ages are measured on Redis's clock, not the workers', since a patient's
// devices can land on different workers and their clocks can disagree by
// more than takeOver. A claim time in the future (Redis's clock stepped
// back) counts as expired, so a condition can't stay silent.
//
// KEYS[1] = condition key, KEYS[2] = conditionsKey; ARGV = alert ID,
// clearAfter ms, takeOver ms, renotify ms, grace ms. Returns {granted (0 or
// 1), the closed condition's alert ID or "", now ms}.
var claimScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local closesAt = now + tonumber(ARGV[2])
local keep = tonumber(ARGV[2]) + tonumber(ARGV[5])
local function hold()
  redis.call('PEXPIRE', KEYS[1], keep)
  redis.call('ZADD', KEYS[2], closesAt, KEYS[1])
end
local function grant(closed)
  redis.call('SET', KEYS[1], 'pending:' .. ARGV[1] .. ':' .. now, 'PX', keep)
  redis.call('ZADD', KEYS[2], closesAt, KEYS[1])
  return {1, closed, now}
end
local cur = redis.call('GET', KEYS[1])
if not cur then return grant('') end
local state, id, at = string.match(cur, '^(%a+):(%x+):(%d+)$')
if not state then return grant('') end
local score = redis.call('ZSCORE', KEYS[2], KEYS[1])
local open = state ~= 'closing' and (not score or tonumber(score) > now)
if id == ARGV[1] then
  if open then hold() end
  return {1, '', now}
end
if not open then
  if state == 'closing' then return grant('') end
  return grant(id)
end
hold()
local age = now - tonumber(at)
if age < 0 or (state == 'pending' and age > tonumber(ARGV[3])) or (state == 'sent' and age > tonumber(ARGV[4])) then
  return grant('')
end
return {0, '', now}
`)

// sentScript marks a claimed alert as published, if the condition still holds
// that claim. KEYS[1] = condition key; ARGV[1] = alert ID.
var sentScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if not cur then return 0 end
local id, at = string.match(cur, '^pending:(%x+):(%d+)$')
if id ~= ARGV[1] then return 0 end
redis.call('SET', KEYS[1], 'sent:' .. id .. ':' .. at, 'KEEPTTL')
return 1
`)

// closingScript takes a condition past its close time for the closer: it
// sets the key to "closing:<alert_id>:<now>" and moves the close time
// takeOver ms on, so if the closer dies before publishing, another takes it
// again then. A condition with no key left (its TTL ran out) is dropped.
// KEYS[1] = condition key, KEYS[2] = conditionsKey; ARGV[1] = takeOver ms.
// Returns {alert ID, now ms}, or nil if there's nothing to close.
var closingScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local score = redis.call('ZSCORE', KEYS[2], KEYS[1])
if not score or tonumber(score) > now then return false end
local state, id = string.match(redis.call('GET', KEYS[1]) or '', '^(%a+):(%x+):%d+$')
if not state then
  redis.call('ZREM', KEYS[2], KEYS[1])
  return false
end
redis.call('SET', KEYS[1], 'closing:' .. id .. ':' .. now, 'KEEPTTL')
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[1]), KEYS[1])
return {id, tostring(now)}
`)

// closedScript removes a condition once its AlertCleared is published, if
// it's still the one closing. A breach may have opened a new condition on
// the key meanwhile, which then owns the key and its close time.
// KEYS[1] = condition key, KEYS[2] = conditionsKey; ARGV[1] = alert ID.
var closedScript = redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if cur and string.match(cur, '^closing:(%x+):') ~= ARGV[1] then return 0 end
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], KEYS[1])
return 1
`)

// granted is claimScript's answer to one claim.
type granted struct {
	ok bool
	// closed is the alert ID of a condition on the claim's key that had
	// closed without the closer reaching it, or "".
	closed string
	// at is Redis's clock when the claim was decided.
	at time.Time
}

// claimConditions applies claims in order, in one pipeline (see claimScript),
// and reports which were granted. A later breach of
// the same condition in the batch is suppressed by an earlier one.
func (w *Windows) claimConditions(ctx context.Context, claims []claim, p claimPolicy) ([]granted, error) {
	pipe := w.rdb.Pipeline()
	cmds := make([]*redis.Cmd, len(claims))
	for i, c := range claims {
		cmds[i] = claimScript.Eval(ctx, pipe, []string{c.key, w.conditions}, c.alertID,
			p.clearAfter.Milliseconds(), p.takeOver.Milliseconds(), p.renotify.Milliseconds(), conditionGrace.Milliseconds())
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("alert condition: %w", err)
	}
	out := make([]granted, len(claims))
	for i, cmd := range cmds {
		r, err := cmd.Slice()
		if err != nil {
			return nil, fmt.Errorf("alert condition: %w", err)
		}
		if len(r) != 3 {
			return nil, errors.New("alert condition: malformed claim reply")
		}
		ok, okOK := r[0].(int64)
		closed, closedOK := r[1].(string)
		ms, msOK := r[2].(int64)
		if !okOK || !closedOK || !msOK {
			return nil, errors.New("alert condition: malformed claim reply")
		}
		out[i] = granted{ok: ok == 1, closed: closed, at: time.UnixMilli(ms).UTC()}
	}
	return out, nil
}

// markSent records that the claims' alerts were published, so later breaches
// don't take their conditions over.
func (w *Windows) markSent(ctx context.Context, claims []claim) error {
	pipe := w.rdb.Pipeline()
	for _, c := range claims {
		sentScript.Eval(ctx, pipe, []string{c.key}, c.alertID)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("alert condition: %w", err)
	}
	return nil
}

// closing is a condition the closer has taken: its key, its latest alert's
// ID, and when it was taken (Redis's clock).
type closing struct {
	key, alertID string
	at           time.Time
}

// takeDue takes up to limit conditions past their close time (see
// closingScript).
func (w *Windows) takeDue(ctx context.Context, limit int64, takeOver time.Duration) ([]closing, error) {
	now, err := w.rdb.Time(ctx).Result()
	if err != nil {
		return nil, fmt.Errorf("alert condition: %w", err)
	}
	keys, err := w.rdb.ZRangeByScore(ctx, w.conditions, &redis.ZRangeBy{
		Min: "-inf", Max: strconv.FormatInt(now.UnixMilli(), 10), Count: limit,
	}).Result()
	if err != nil || len(keys) == 0 {
		return nil, wrapCondition(err)
	}
	pipe := w.rdb.Pipeline()
	cmds := make([]*redis.Cmd, len(keys))
	for i, k := range keys {
		cmds[i] = closingScript.Eval(ctx, pipe, []string{k, w.conditions}, takeOver.Milliseconds())
	}
	// A nil reply (nothing to close) fails its command with redis.Nil, and
	// so Exec; the other commands' replies still stand.
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, wrapCondition(err)
	}
	var out []closing
	for i, cmd := range cmds {
		r, err := cmd.StringSlice()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return nil, wrapCondition(err)
		}
		if len(r) != 2 {
			return nil, errors.New("alert condition: malformed closing reply")
		}
		ms, err := strconv.ParseInt(r[1], 10, 64)
		if err != nil {
			return nil, errors.New("alert condition: malformed closing reply")
		}
		out = append(out, closing{key: keys[i], alertID: r[0], at: time.UnixMilli(ms).UTC()})
	}
	return out, nil
}

// markClosed removes conditions whose AlertCleared is published (see
// closedScript).
func (w *Windows) markClosed(ctx context.Context, cs []closing) error {
	pipe := w.rdb.Pipeline()
	for _, c := range cs {
		closedScript.Eval(ctx, pipe, []string{c.key, w.conditions}, c.alertID)
	}
	_, err := pipe.Exec(ctx)
	return wrapCondition(err)
}

func wrapCondition(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("alert condition: %w", err)
}
