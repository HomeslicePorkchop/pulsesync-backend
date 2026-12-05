package workers

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// The heartbeat detector (#13) flags devices that stop sending. Every frame
// a worker consumes records its device's last arrival in Redis; every worker
// sweeps for devices silent longer than the heartbeat timeout, publishing a
// DISCONNECTED DeviceStatus and a disconnect Alert (METRIC_DEVICE_CONNECTION)
// for each, and alerting again every renotify while the device stays silent.
// The device's next frame publishes an ONLINE DeviceStatus and the
// AlertCleared of its latest disconnect alert. As with the windows, the
// state lives only in Redis, so any worker can sweep any device and killing
// workers doesn't stop detection.

// DeviceStatusTopic is the Kafka topic DeviceStatus changes are published to,
// for the API's live feed.
const DeviceStatusTopic = "device-status"

// devicesKey is a sorted set of device IDs, scored by when the sweep next
// has to look at each (Redis's clock, ms): its last frame plus the timeout
// while it's online, its next renotify while it's disconnected, and the
// takeOver of a sweep that took it. Like conditionsKey, it and the device
// keys need a single Redis, not Redis Cluster.
const devicesKey = "device-heartbeats"

const (
	// deviceForget is how long a device's state outlives its last frame. A
	// device silent this long is dropped: it stops alerting, and the API's
	// open alerts forget it after their lookback. A device that sends again
	// later starts afresh, with no ONLINE change.
	deviceForget = 24 * time.Hour
	// sweepBatch is the most devices one sweep takes at a time.
	sweepBatch = 500
	// sweepTakeOver is how long a device a sweep took stays with it before
	// another sweep may take it again: far less than claimTakeOver, so a
	// worker that dies mid-sweep delays detection by seconds, keeping it
	// within 10 s. Taking a device again early only publishes its status and
	// alert again, under the same alert ID, which the alert service drops.
	sweepTakeOver = 2 * time.Second
	// disconnectSeverity is the disconnect alerts' severity.
	disconnectSeverity = pulsesyncv1.Severity_SEVERITY_WARNING
)

// deviceKey is a device's state: a hash of its patient, its last frame's
// arrival ("seen", µs, as Windows orders readings), sent_at and ingested_at
// (ns), its state ("online" or "down"), the disconnect alerts published for
// its current silence ("n") and the latest one's ID ("aid"), when a sweep
// took it ("taken", Redis ms, while the sweep publishes), and a reconnect
// not yet announced ("back", see seenScript).
func deviceKey(deviceID string) string {
	return "device:{" + deviceID + "}"
}

// seenScript records a device's newest frame in a batch. A frame that
// arrived before the recorded one (a backlog, or a redelivery from before a
// later frame) changes nothing. One that arrived after it marks the device
// online and due for a sweep timeout ms from now; if the device was
// disconnected or a sweep had taken it, it also sets "back" to the silence
// it ended and the alerts to clear: "<patient>|<seen>|<the latest published
// alert's ID>|<the index of an alert a sweep is publishing>", either of the
// last two empty if there's none. Both are cleared because the publish in
// flight may fail, leaving the published one open. "back" stays
// until doneScript removes it, once the reconnect is published, and the
// same frame delivered again returns it again, so a reconnect whose publish
// failed is announced when its batch is redelivered.
//
// KEYS[1] = device key, KEYS[2] = devicesKey; ARGV = patient ID, seen µs,
// sent_at ns, ingested_at ns, timeout ms, forget ms, device ID. Returns
// "back", or nil. A "seen" that isn't a number counts as none, so state
// this build didn't write can't fail every delivery of the device's frames.
var seenScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local h = redis.call('HMGET', KEYS[1], 'patient', 'seen', 'state', 'n', 'taken', 'back', 'aid')
local seen = tonumber(ARGV[2])
local cur = tonumber(h[2])
if cur then
  if seen < cur then return false end
  if seen == cur then return h[6] end
end
local back = h[6]
if h[1] and cur and (h[3] == 'down' or h[5]) then
  local published, inflight = '', ''
  if h[3] == 'down' and h[7] then published = h[7] end
  if h[5] then inflight = tostring(math.floor(tonumber(h[4]) or 0)) end
  if published ~= '' or inflight ~= '' then
    back = h[1] .. '|' .. h[2] .. '|' .. published .. '|' .. inflight
  end
end
redis.call('HSET', KEYS[1], 'patient', ARGV[1], 'seen', ARGV[2], 'sent', ARGV[3], 'ingested', ARGV[4], 'state', 'online', 'n', 0)
redis.call('HDEL', KEYS[1], 'taken', 'aid')
if back then redis.call('HSET', KEYS[1], 'back', back) end
redis.call('PEXPIRE', KEYS[1], ARGV[6])
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[5]), ARGV[7])
return back
`)

// doneScript removes a reconnect from "back" once it's published, unless a
// newer one replaced it. KEYS[1] = device key; ARGV[1] = "back".
var doneScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'back') ~= ARGV[1] then return 0 end
redis.call('HDEL', KEYS[1], 'back')
return 1
`)

// takeScript takes a device the sweep is due to look at, by now and by the
// time the workers have caught up to (see caughtUp): it sets "taken" to now
// and moves its score takeOver ms on, so if the sweep dies before
// publishing, another takes it again then. A device with no state left (its
// key expired after deviceForget) is dropped. KEYS[1] = device key,
// KEYS[2] = devicesKey; ARGV = device ID, takeOver ms, caught up to ms.
// Returns {patient, seen, sent, ingested, state, n, now ms}, or nil.
var takeScript = redis.NewScript(`
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = math.min(now, tonumber(ARGV[3]))
local score = redis.call('ZSCORE', KEYS[2], ARGV[1])
if not score or tonumber(score) > due then return false end
local h = redis.call('HMGET', KEYS[1], 'patient', 'seen', 'sent', 'ingested', 'state', 'n')
if not h[1] or not h[2] then
  redis.call('ZREM', KEYS[2], ARGV[1])
  return false
end
redis.call('HSET', KEYS[1], 'taken', now)
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[2]), ARGV[1])
return {h[1], h[2], h[3] or '0', h[4] or '0', h[5] or 'online', h[6] or '0', tostring(now)}
`)

// downScript marks a taken device disconnected once its alert is
// published, if the sweep still holds it (no frame arrived meanwhile): one
// more alert for this silence, its ID, and the next renotify ms from now.
// KEYS[1] = device key, KEYS[2] = devicesKey; ARGV = device ID, taken ms,
// renotify ms, alert ID. Returns 1 if it marked the device, 0 if a frame
// arrived meanwhile, and -1 if another sweep took the device again.
var downScript = redis.NewScript(`
local taken = redis.call('HGET', KEYS[1], 'taken')
if taken ~= ARGV[2] then
  if taken then return -1 end
  return 0
end
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('HSET', KEYS[1], 'state', 'down', 'aid', ARGV[4])
redis.call('HINCRBY', KEYS[1], 'n', 1)
redis.call('HDEL', KEYS[1], 'taken')
redis.call('ZADD', KEYS[2], now + tonumber(ARGV[3]), ARGV[1])
return 1
`)

// Devices keeps each device's heartbeat state in Redis.
type Devices struct {
	rdb redis.Cmdable
	log *slog.Logger
	// timeout is how long a device may be silent before it's flagged.
	timeout time.Duration
	// due is the devices' sorted set, devicesKey; the integration tests use
	// their own, out of the running workers' way.
	due string
}

// NewDevices returns heartbeat state stored in rdb, flagging devices silent
// longer than timeout.
func NewDevices(rdb redis.Cmdable, timeout time.Duration, log *slog.Logger) *Devices {
	return &Devices{rdb: rdb, log: log, timeout: timeout, due: devicesKey}
}

// reconnect is a device that sent again after a silence it was flagged for.
type reconnect struct {
	deviceID string
	// seen is when the frame that ended the silence arrived.
	seen time.Time
	// back is the silence ended, as seenScript stores it, for done.
	back string
	// The silence's patient and last arrival, the ID of its latest published
	// alert ("" if none), and the index of an alert a sweep was publishing
	// (-1 if none), which with the others names that alert.
	patientID   string
	silentSince time.Time
	published   string
	inflight    int
}

// seen records the newest frame of each device in frames (see seenScript),
// and returns the devices it found sending again, including any whose
// reconnect is recorded but not yet announced. now is the worker's clock,
// which caps arrivals as Windows.Add does. It's safe to repeat after an
// error. A reconnect it can't parse is logged and removed rather than
// failing the batch, which would be redelivered to fail the same way.
func (d *Devices) seen(ctx context.Context, frames []*pulsesyncv1.TelemetryFrame, now time.Time) ([]reconnect, error) {
	newest := map[string]*pulsesyncv1.TelemetryFrame{}
	var order []string
	for _, f := range frames {
		cur, ok := newest[f.GetDeviceId()]
		if !ok {
			order = append(order, f.GetDeviceId())
		}
		if !ok || arrival(f, now).After(arrival(cur, now)) {
			newest[f.GetDeviceId()] = f
		}
	}
	pipe := d.rdb.Pipeline()
	cmds := make([]*redis.Cmd, len(order))
	for i, id := range order {
		f := newest[id]
		cmds[i] = seenScript.Eval(ctx, pipe, []string{deviceKey(id), d.due}, f.GetPatientId(),
			arrival(f, now).UnixMicro(), f.GetSentAt().AsTime().UnixNano(), f.GetIngestedAt().AsTime().UnixNano(),
			d.timeout.Milliseconds(), deviceForget.Milliseconds(), id)
	}
	// A nil reply (no reconnect) fails its command with redis.Nil, and so
	// Exec; the other commands' replies still stand.
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, wrapHeartbeat(err)
	}
	var out, malformed []reconnect
	for i, cmd := range cmds {
		back, err := cmd.Text()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return nil, wrapHeartbeat(err)
		}
		r, ok := parseBack(back)
		if !ok {
			d.log.Error("malformed device reconnect dropped", slog.String("device_id", order[i]))
			malformed = append(malformed, reconnect{deviceID: order[i], back: back})
			continue
		}
		r.deviceID, r.seen = order[i], arrival(newest[order[i]], now)
		out = append(out, r)
	}
	if len(malformed) > 0 {
		if err := d.done(ctx, malformed); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func parseBack(back string) (reconnect, bool) {
	parts := strings.Split(back, "|")
	if len(parts) != 4 || parts[0] == "" || (parts[2] == "" && parts[3] == "") {
		return reconnect{}, false
	}
	us, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return reconnect{}, false
	}
	r := reconnect{back: back, patientID: parts[0], silentSince: time.UnixMicro(us).UTC(), published: parts[2], inflight: -1}
	if parts[3] != "" {
		if r.inflight, err = strconv.Atoi(parts[3]); err != nil || r.inflight < 0 {
			return reconnect{}, false
		}
	}
	return r, true
}

// done records that reconnects were announced (see doneScript).
func (d *Devices) done(ctx context.Context, rs []reconnect) error {
	pipe := d.rdb.Pipeline()
	for _, r := range rs {
		doneScript.Eval(ctx, pipe, []string{deviceKey(r.deviceID)}, r.back)
	}
	_, err := pipe.Exec(ctx)
	return wrapHeartbeat(err)
}

// silent is a device a sweep has taken.
type silent struct {
	deviceID, patientID string
	// seen, sentAt and ingestedAt are its last frame's.
	seen, sentAt, ingestedAt time.Time
	// down is whether it was already flagged, so this is a renotify.
	down bool
	// alerts is how many disconnect alerts this silence has had.
	alerts int
	// taken is when the sweep took it (Redis's clock).
	taken time.Time
	// alertID is the alert the sweep publishes for it, set before markDown.
	alertID string
}

// takenDevices is what one takeDue found.
type takenDevices struct {
	silent []silent
	// scanned is how many due devices it looked at, taken or not: a full
	// batch means more may be due.
	scanned int
	// dropped are devices whose state was malformed, which it deleted.
	dropped []string
}

// takeDue takes up to limit devices the sweep is due to look at, by now and
// by upTo, the time the workers have caught up to (see takeScript). A device
// whose state it can't parse is deleted, so it starts afresh with its next
// frame, rather than holding up the rest.
func (d *Devices) takeDue(ctx context.Context, limit int64, takeOver time.Duration, upTo time.Time) (takenDevices, error) {
	now, err := d.rdb.Time(ctx).Result()
	if err != nil {
		return takenDevices{}, wrapHeartbeat(err)
	}
	ids, err := d.rdb.ZRangeByScore(ctx, d.due, &redis.ZRangeBy{
		Min: "-inf", Max: strconv.FormatInt(min(now.UnixMilli(), upTo.UnixMilli()), 10), Count: limit,
	}).Result()
	if err != nil || len(ids) == 0 {
		return takenDevices{}, wrapHeartbeat(err)
	}
	pipe := d.rdb.Pipeline()
	cmds := make([]*redis.Cmd, len(ids))
	for i, id := range ids {
		cmds[i] = takeScript.Eval(ctx, pipe, []string{deviceKey(id), d.due}, id, takeOver.Milliseconds(), upTo.UnixMilli())
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return takenDevices{}, wrapHeartbeat(err)
	}
	out := takenDevices{scanned: len(ids)}
	for i, cmd := range cmds {
		r, err := cmd.StringSlice()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return takenDevices{}, wrapHeartbeat(err)
		}
		s, ok := parseTaken(ids[i], r)
		if !ok {
			out.dropped = append(out.dropped, ids[i])
			continue
		}
		out.silent = append(out.silent, s)
	}
	if len(out.dropped) > 0 {
		pipe := d.rdb.Pipeline()
		for _, id := range out.dropped {
			pipe.Del(ctx, deviceKey(id))
			pipe.ZRem(ctx, d.due, id)
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return takenDevices{}, wrapHeartbeat(err)
		}
	}
	return out, nil
}

func parseTaken(deviceID string, r []string) (silent, bool) {
	if len(r) != 7 {
		return silent{}, false
	}
	var n [5]int64
	for i, j := range []int{1, 2, 3, 5, 6} {
		v, err := strconv.ParseInt(r[j], 10, 64)
		if err != nil || v < 0 {
			return silent{}, false
		}
		n[i] = v
	}
	return silent{
		deviceID: deviceID, patientID: r[0],
		seen: time.UnixMicro(n[0]).UTC(), sentAt: time.Unix(0, n[1]).UTC(), ingestedAt: time.Unix(0, n[2]).UTC(),
		down: r[4] == "down", alerts: int(n[3]), taken: time.UnixMilli(n[4]).UTC(),
	}, true
}

// markDown records that taken devices' alerts were published (see
// downScript). It reports, for each, whether its publish stands as the
// device's: false if another sweep took it again, to publish it too.
func (d *Devices) markDown(ctx context.Context, ss []silent, renotify time.Duration) ([]bool, error) {
	pipe := d.rdb.Pipeline()
	cmds := make([]*redis.Cmd, len(ss))
	for i, s := range ss {
		cmds[i] = downScript.Eval(ctx, pipe, []string{deviceKey(s.deviceID), d.due}, s.deviceID, s.taken.UnixMilli(), renotify.Milliseconds(), s.alertID)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, wrapHeartbeat(err)
	}
	ours := make([]bool, len(ss))
	for i, cmd := range cmds {
		v, err := cmd.Int()
		if err != nil {
			return nil, wrapHeartbeat(err)
		}
		ours[i] = v >= 0
	}
	return ours, nil
}

func wrapHeartbeat(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("heartbeat: %w", err)
}

// disconnectID derives the ID of a silence's alert'th alert, keyed as
// alertIDs.of, from the device, its patient and its last arrival, so a
// retried sweep publishes the same ID and a reconnect can name one still
// being published.
func (k alertIDs) disconnectID(deviceID, patientID string, silentSince time.Time, alert int) string {
	mac := hmac.New(sha256.New, k.key)
	mac.Write([]byte("disconnect|" + patientID + "|" + deviceID + "|" +
		strconv.FormatInt(silentSince.UnixMicro(), 10) + "|" + strconv.Itoa(alert)))
	return hex.EncodeToString(mac.Sum(nil)[:16])
}

// heartbeats is the consumer's side of the detector: recording frames and
// announcing reconnects.
type heartbeats struct {
	seen func(context.Context, []*pulsesyncv1.TelemetryFrame, time.Time) ([]reconnect, error)
	done func(context.Context, []reconnect) error
	ids  alertIDs
}

// reconnected returns the ONLINE DeviceStatus of each reconnect, and the
// AlertCleared of its silence's latest published alert and of any alert a
// sweep was publishing, detected at now. A clear for an alert that's never
// published is harmless: the API and clients ignore a clear that isn't for
// a condition's latest alert.
func (h *heartbeats) reconnected(rs []reconnect, now time.Time) ([]*pulsesyncv1.DeviceStatus, []*pulsesyncv1.AlertCleared) {
	statuses := make([]*pulsesyncv1.DeviceStatus, len(rs))
	var cleared []*pulsesyncv1.AlertCleared
	at := timestamppb.New(now)
	clearAlert := func(r reconnect, id string) {
		cleared = append(cleared, &pulsesyncv1.AlertCleared{
			AlertId: id, PatientId: r.patientID, Metric: pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION, Severity: disconnectSeverity,
			ClearedAt: at,
		})
	}
	for i, r := range rs {
		statuses[i] = &pulsesyncv1.DeviceStatus{
			DeviceId: r.deviceID, LastSeenAt: timestamppb.New(r.seen),
			State: pulsesyncv1.DeviceState_DEVICE_STATE_ONLINE, DetectedAt: at,
		}
		if r.published != "" {
			clearAlert(r, r.published)
		}
		if r.inflight >= 0 {
			if id := h.ids.disconnectID(r.deviceID, r.patientID, r.silentSince, r.inflight); id != r.published {
				clearAlert(r, id)
			}
		}
	}
	return statuses, cleared
}

// sweeper flags silent devices: every worker runs one, and takeScript hands
// each due device to one of them at a time. One that dies part way is
// taken again after takeOver, so each disconnect is announced at least once.
// It only looks at devices due by the time the workers have caught up to
// (caughtUp.upTo), so a device whose frames are still on the topic isn't
// flagged.
type sweeper struct {
	take        func(ctx context.Context, limit int64, takeOver time.Duration, upTo time.Time) (takenDevices, error)
	upTo        func() time.Time
	publish     publishFunc
	markDown    func(context.Context, []silent, time.Duration) ([]bool, error)
	ids         alertIDs
	timeout     time.Duration
	renotify    time.Duration
	takeOver    time.Duration
	batch       int64
	stepTimeout time.Duration
	now         func() time.Time
	m           *metrics
	log         *slog.Logger

	// pending is a publish that outlasted stepTimeout, as in closer: the
	// next sweep waits for it rather than starting another.
	pending         <-chan error
	pendingSilent   []silent
	pendingAlerts   []*pulsesyncv1.Alert
	pendingStatuses []*pulsesyncv1.DeviceStatus
	pendingScanned  int
	pendingLate     bool
}

// errSweepPending is sweep's answer while a publish it has reported as late
// is still pending: not a new failure, as nothing was tried again.
var errSweepPending = errors.New("heartbeat: waiting for a pending publish")

// run sweeps every interval until ctx is cancelled. A sweep interrupted by
// shutdown is left for another worker.
func (s *sweeper) run(ctx context.Context, interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		s.sweepDue(ctx)
	}
}

// sweepDue sweeps until no full batch of due devices is left. A full batch,
// even of devices dropped rather than taken, may mean more are due, so it
// carries on without waiting.
func (s *sweeper) sweepDue(ctx context.Context) {
	for {
		n, err := s.sweep(ctx)
		if errors.Is(err, errSweepPending) {
			s.log.Debug("the heartbeat sweep waits for a pending publish")
			return
		}
		if err != nil {
			if ctx.Err() == nil {
				s.m.heartbeatErrors.Inc()
				s.m.countRejected(err)
				s.log.Warn("heartbeat sweep failed; retrying", slog.Any("error", err))
			}
			return
		}
		if int64(n) < s.batch {
			return
		}
	}
}

// sweep takes the due devices, publishes their alerts (and, for those newly
// silent, their DISCONNECTED status) and marks them disconnected, each step
// bounded by stepTimeout. It returns how many due devices it looked at. If a
// publish is pending, it waits for that instead of taking more.
func (s *sweeper) sweep(ctx context.Context) (int, error) {
	if s.pending == nil {
		stepCtx, cancel := context.WithTimeout(ctx, s.stepTimeout)
		taken, err := s.take(stepCtx, s.batch, s.takeOver, s.upTo())
		cancel()
		if err != nil {
			return 0, err
		}
		for _, id := range taken.dropped {
			s.log.Error("device with malformed heartbeat state dropped", slog.String("device_id", id))
		}
		ss := taken.silent
		if len(ss) == 0 {
			return taken.scanned, nil
		}
		now := s.now()
		detectedAt := timestamppb.New(now)
		alerts := make([]*pulsesyncv1.Alert, len(ss))
		var statuses []*pulsesyncv1.DeviceStatus
		for i, d := range ss {
			alerts[i] = s.alert(d, now, detectedAt)
			ss[i].alertID = alerts[i].GetAlertId()
			if !d.down {
				statuses = append(statuses, &pulsesyncv1.DeviceStatus{
					DeviceId: d.deviceID, LastSeenAt: timestamppb.New(d.seen),
					State: pulsesyncv1.DeviceState_DEVICE_STATE_DISCONNECTED, DetectedAt: detectedAt,
				})
			}
		}
		s.pending, s.pendingSilent, s.pendingAlerts, s.pendingStatuses = s.publish(alerts, nil, statuses), ss, alerts, statuses
		s.pendingScanned = taken.scanned
	}
	stepCtx, cancel := context.WithTimeout(ctx, s.stepTimeout)
	defer cancel()
	select {
	case err := <-s.pending:
		ss, alerts, statuses, scanned := s.pendingSilent, s.pendingAlerts, s.pendingStatuses, s.pendingScanned
		s.pending, s.pendingSilent, s.pendingAlerts, s.pendingStatuses, s.pendingScanned, s.pendingLate = nil, nil, nil, nil, 0, false
		if err != nil {
			// Left taken in Redis, to be taken again after takeOver.
			return 0, err
		}
		markCtx, cancel := context.WithTimeout(ctx, s.stepTimeout)
		defer cancel()
		ours, err := s.markDown(markCtx, ss, s.renotify)
		if err != nil {
			// Taken again after takeOver, and counted then.
			return 0, err
		}
		// Only the devices whose publish stands are counted: one another
		// sweep took again is counted by that sweep.
		j := 0
		for i, d := range ss {
			var st *pulsesyncv1.DeviceStatus
			if !d.down {
				st, j = statuses[j], j+1
			}
			if !ours[i] {
				continue
			}
			if st != nil {
				s.m.disconnects.Inc()
				s.m.disconnectDelay.Observe(st.GetDetectedAt().AsTime().Sub(st.GetLastSeenAt().AsTime()).Seconds())
				s.log.Info("device disconnected", slog.Any("status", st))
			}
			a := alerts[i]
			s.m.alerts.WithLabelValues(metricLabel(a.GetMetric()), severityLabel(a.GetSeverity())).Inc()
			s.log.Info("alert published", slog.Any("alert", a))
		}
		return scanned, nil
	case <-stepCtx.Done():
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if !s.pendingLate {
			s.pendingLate = true
			return 0, fmt.Errorf("heartbeat: disconnects not published within %v; still waiting: %w", s.stepTimeout, stepCtx.Err())
		}
		return 0, errSweepPending
	}
}

// alert is the disconnect alert for a taken device, detected at now.
func (s *sweeper) alert(d silent, now time.Time, detectedAt *timestamppb.Timestamp) *pulsesyncv1.Alert {
	return &pulsesyncv1.Alert{
		AlertId:   s.ids.disconnectID(d.deviceID, d.patientID, d.seen, d.alerts),
		PatientId: d.patientID,
		Metric:    pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION,
		Value:     now.Sub(d.seen).Seconds(),
		Threshold: s.timeout.Seconds(),
		Severity:  disconnectSeverity,
		Hops: &pulsesyncv1.HopTimestamps{
			SentAt:     timestamppb.New(d.sentAt),
			IngestedAt: timestamppb.New(d.ingestedAt),
			DetectedAt: detectedAt,
		},
	}
}
