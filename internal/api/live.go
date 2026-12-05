package api

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

// Topics the live feed forwards.
const (
	telemetryTopic    = "telemetry"
	alertsTopic       = "alerts"
	clearsTopic       = "alert-clears"
	deviceStatusTopic = "device-status"
)

const (
	// liveAuthTimeout is how long a new connection has to send its LiveAuth.
	liveAuthTimeout = 5 * time.Second
	// liveCloseTimeout bounds closing a connection: sending the close and
	// waiting for the client's. The library gives each step 5 s but doesn't
	// time its reads of the rest of a client's frame (#129). A client that
	// answers takes milliseconds; this stays within shutdownTimeout.
	liveCloseTimeout = 5 * time.Second
	// maxLiveMessage bounds a client message.
	maxLiveMessage = 8 << 10
	// maxSubscribedPatients and maxSubscribedWards bound a LiveSubscribe.
	maxSubscribedPatients = 500
	maxSubscribedWards    = 20
	// maxAckMessage bounds each part of an ack, well under the 32 KiB a Go
	// client reads by default (#73).
	maxAckMessage = 16 << 10
	// ackRate and ackBurst limit the requests that build an ack, auths and
	// subscribes, per connection: each holds up every alert and clear while
	// its ack is built (#73).
	ackRate  = 1 // per second
	ackBurst = 5
	// userAckRate and userAckBurst limit the same requests across all of a
	// user's connections on an instance, so reconnecting or opening more
	// can't get around the limit (#73). The bucket outlives the connections.
	userAckRate  = 5 // per second
	userAckBurst = 40
	// maxUserConnections bounds one user's live connections on an instance
	// (#73). A newer one closes the oldest only if it has stopped answering
	// pings (a dropped network); otherwise the newer one is refused.
	maxUserConnections = 10
	// sendQueue is how many events a connection may fall behind by before
	// it's closed, so one slow client can't hold up the others.
	sendQueue = 256
	// pingInterval keeps idle connections open through proxies, finds dead
	// ones, and is when a connection's user is checked against the staff
	// list again.
	pingInterval = 30 * time.Second
	// writeTimeout bounds sending one message or ping.
	writeTimeout = 10 * time.Second
	// alertMemory is how long an alert_id is remembered, so a republished
	// alert (a redelivered trigger, #7) reaches clients once.
	alertMemory = 10 * time.Minute
	// maxFrameAge is the oldest ingested_at forwarded (see telemetry.Decode).
	maxFrameAge = 7 * 24 * time.Hour
)

// Close codes the live feed uses besides the standard ones.
const (
	closeBadRequest      websocket.StatusCode = 4400
	closeUnauthenticated websocket.StatusCode = 4401
	closeForbidden       websocket.StatusCode = 4403
	closeAuthTimeout     websocket.StatusCode = 4408
	closeSuperseded      websocket.StatusCode = 4409
	closeTooManyRequests websocket.StatusCode = 4429
)

// liveEvent is an event encoded once for every connection it goes to.
type liveEvent struct {
	kind      string
	patientID string
	data      []byte
}

// closeReason is why the server closes a connection.
type closeReason struct {
	code   websocket.StatusCode
	reason string
	metric string
}

// refusesRequest reports whether r refuses a request, rather than closing
// for another reason.
func (r closeReason) refusesRequest() bool {
	return r.code == closeBadRequest || r.code == closeTooManyRequests || r.code == websocket.StatusMessageTooBig
}

// closeShutdown is the close at shutdown.
var closeShutdown = closeReason{websocket.StatusGoingAway, "server shutting down", "shutdown"}

// liveConn is one client's connection and subscriptions.
type liveConn struct {
	out  chan []byte
	kill chan closeReason
	// alive is when the connection was opened or last answered a ping, in
	// Unix nanoseconds.
	alive atomic.Int64

	mu       sync.Mutex
	patients map[string]bool
	wards    map[string]bool
}

func newLiveConn() *liveConn {
	c := &liveConn{out: make(chan []byte, sendQueue), kill: make(chan closeReason, 1)}
	c.alive.Store(time.Now().UnixNano())
	return c
}

func (c *liveConn) wants(patientID, ward string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.patients[patientID] || (ward != "" && c.wards[ward])
}

func (c *liveConn) subscribe(s *pulsesyncv1.LiveSubscribe) {
	patients := make(map[string]bool, len(s.GetPatientIds()))
	for _, id := range s.GetPatientIds() {
		patients[id] = true
	}
	wards := make(map[string]bool, len(s.GetWards()))
	for _, w := range s.GetWards() {
		wards[w] = true
	}
	c.mu.Lock()
	c.patients, c.wards = patients, wards
	c.mu.Unlock()
}

// send queues an event, or closes the connection if its queue is full.
func (c *liveConn) send(b []byte) bool {
	select {
	case c.out <- b:
		return true
	default:
		c.close(closeReason{websocket.StatusTryAgainLater, "too slow; reconnect", "slow"})
		return false
	}
}

// close asks the connection's writer to close it, once.
func (c *liveConn) close(r closeReason) {
	select {
	case c.kill <- r:
	default:
	}
}

// hub routes events from Kafka to the connections subscribed to them, and
// keeps the open alert conditions for acks to report (#36).
type hub struct {
	mu    sync.RWMutex
	conns map[*liveConn]struct{}
	// users holds each user's connections, oldest first, and ack bucket.
	users map[string]*liveUser
	dir   atomic.Pointer[directory]
	m     *metrics

	// alertsMu orders changes to open with the events that report them, and
	// with acks: an ack reports open as it was when it was queued, and every
	// alert or clear queued after it is newer.
	alertsMu sync.Mutex
	// open holds each patient's open conditions' latest alerts.
	open map[string]map[condition]openAlert
	// closed holds the alerts cleared within the lookback, by alert_id, so
	// an alert handled after its own clear doesn't reopen its condition:
	// Kafka keeps no order between the alerts and clears topics.
	closed map[string]closedAlert
	// lastClear holds each patient's conditions' last closes, within the
	// lookback, so an alert detected before the alert a clear closed doesn't
	// reopen its condition: the workers clear only a condition's latest
	// alert, so a late older one has no clear of its own.
	lastClear map[string]map[condition]conditionClear
	// lookback is how long a condition stays open without a newer alert, in
	// case its clear never comes (Config.OpenAlertsLookback).
	lookback time.Duration
	now      func() time.Time
}

// condition identifies an alert condition within a patient's, as the
// workers' rules do.
type condition struct {
	metric   pulsesyncv1.Metric
	severity pulsesyncv1.Severity
	window   time.Duration
}

func conditionOf(metric pulsesyncv1.Metric, severity pulsesyncv1.Severity, window *durationpb.Duration) condition {
	return condition{metric, severity, window.AsDuration()}
}

// openAlert is an open condition's latest alert, and when it was published.
type openAlert struct {
	alert *pulsesyncv1.Alert
	at    time.Time
}

// conditionClear is a condition's last close: when the alert the clear
// closed was detected (the workers' clock, as an alert's), when the workers
// closed it (Redis's), and when the clear was published.
type conditionClear struct {
	detected  time.Time
	clearedAt time.Time
	at        time.Time
}

// liveUser is a user's connections on the instance, oldest first, and the
// bucket their acks share.
type liveUser struct {
	conns []*liveConn
	acks  *ackLimiter
}

// detectedTime is when a was detected, by the worker's clock.
func detectedTime(a *pulsesyncv1.Alert) time.Time { return a.GetHops().GetDetectedAt().AsTime() }

// ordered reports whether a's condition keeps the alert detected latest. A
// device-connection condition covers every one of the patient's devices,
// each alerting and clearing on its own, so there the latest to arrive holds
// it, as before #107.
func ordered(a *pulsesyncv1.Alert) bool {
	return a.GetMetric() != pulsesyncv1.Metric_METRIC_DEVICE_CONNECTION
}

// closedAlert is a cleared alert's clear event, when it was published, and
// when the workers closed the condition.
type closedAlert struct {
	e         liveEvent
	at        time.Time
	clearedAt time.Time
}

func newHub(m *metrics, lookback time.Duration) *hub {
	h := &hub{
		conns: map[*liveConn]struct{}{}, users: map[string]*liveUser{}, m: m,
		open: map[string]map[condition]openAlert{}, closed: map[string]closedAlert{}, lastClear: map[string]map[condition]conditionClear{},
		lookback: lookback, now: time.Now,
	}
	h.dir.Store(&directory{})
	return h
}

// alerted records a's condition as open, as of at, and sends the event to
// subscribers if live. If a was cleared already, its condition is closed,
// and subscribers are sent the clear again after it.
func (h *hub) alerted(a *pulsesyncv1.Alert, at time.Time, e liveEvent, live bool) {
	h.alertsMu.Lock()
	defer h.alertsMu.Unlock()
	if cl, ok := h.closed[a.GetAlertId()]; ok {
		// a's clear closed the condition, so an alert holding it from
		// before the close (one a replaced) is closed too. One detected
		// after it reopened the condition: a's produce may have been held up
		// past its close, landing after the newer alert. detected_at is the
		// worker's clock and cleared_at Redis's, but a replaced alert is a
		// renotify time or more older than the close.
		cond := conditionOf(a.GetMetric(), a.GetSeverity(), a.GetWindow())
		byCondition := h.open[a.GetPatientId()]
		if o, ok := byCondition[cond]; ok && detectedTime(o.alert).Before(cl.clearedAt) {
			delete(byCondition, cond)
			if len(byCondition) == 0 {
				delete(h.open, a.GetPatientId())
			}
		}
		// a's clear closed the condition, so an alert detected before a
		// that lands later doesn't reopen it either.
		if _, held := byCondition[cond]; !held && ordered(a) {
			h.recordClear(a.GetPatientId(), cond, openAlert{a, at}, cl.clearedAt, cl.at)
		}
		if live {
			h.publish(e)
			h.publish(cl.e)
		}
		return
	}
	cond := conditionOf(a.GetMetric(), a.GetSeverity(), a.GetWindow())
	byCondition := h.open[a.GetPatientId()]
	o, held := byCondition[cond]
	// An alert detected before the alert its condition's last clear closed
	// landed late (its produce held up past that renotify): it doesn't
	// reopen the condition. Both times are the workers' clocks. Clients get
	// it all the same, followed by a clear naming it, as of that close, so
	// they don't reopen it either.
	if lc, ok := h.lastClear[a.GetPatientId()][cond]; !held && ok && ordered(a) && a.GetHops().GetDetectedAt() != nil && detectedTime(a).Before(lc.detected) {
		h.m.liveLateAlerts.Inc()
		if live {
			h.publish(e)
			h.publishClear(a, lc.clearedAt)
		}
		return
	}
	// One detected before the alert holding the condition landed late too,
	// and doesn't replace it, or the newer one's clear wouldn't close the
	// condition (#107). Clients get it all the same; they keep the alert
	// detected latest too.
	if !held || !ordered(a) || !detectedTime(a).Before(detectedTime(o.alert)) {
		if byCondition == nil {
			byCondition = map[condition]openAlert{}
			h.open[a.GetPatientId()] = byCondition
		}
		byCondition[cond] = openAlert{a, at}
	}
	if live {
		h.publish(e)
	}
}

// recordClear records that the clear of o, as of clearedAt and published
// at, closed patient's cond, unless a later close is recorded. o's detected
// time is taken no later than when the API read it, so a worker clock
// running fast can't stretch what's held back. The caller holds alertsMu.
func (h *hub) recordClear(patient string, cond condition, o openAlert, clearedAt, at time.Time) {
	detected := detectedTime(o.alert)
	if detected.After(o.at) {
		detected = o.at
	}
	if lc, ok := h.lastClear[patient][cond]; ok && !detected.After(lc.detected) {
		return
	}
	if h.lastClear[patient] == nil {
		h.lastClear[patient] = map[condition]conditionClear{}
	}
	h.lastClear[patient][cond] = conditionClear{detected, clearedAt, at}
}

// publishClear sends subscribers a clear for a, as of clearedAt. The caller
// holds alertsMu.
func (h *hub) publishClear(a *pulsesyncv1.Alert, clearedAt time.Time) {
	c := &pulsesyncv1.AlertCleared{
		AlertId: a.GetAlertId(), PatientId: a.GetPatientId(), Metric: a.GetMetric(), Severity: a.GetSeverity(),
		Window: a.GetWindow(), ClearedAt: timestamppb.New(clearedAt),
	}
	b, err := protojson.Marshal(&pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_AlertCleared{AlertCleared: c}})
	if err != nil {
		return // not reachable: every field is valid
	}
	h.publish(liveEvent{kind: clearsTopic, patientID: a.GetPatientId(), data: b})
}

// cleared records c's alert as cleared, as of at, closes its condition if
// that's still the alert holding it, and sends the event to subscribers if
// live. A clear for a condition a newer alert reopened is sent too; clients
// ignore it. It reports false, sending nothing, for a repeated clear.
func (h *hub) cleared(c *pulsesyncv1.AlertCleared, at time.Time, e liveEvent, live bool) bool {
	h.alertsMu.Lock()
	defer h.alertsMu.Unlock()
	if _, ok := h.closed[c.GetAlertId()]; ok {
		return false
	}
	h.closed[c.GetAlertId()] = closedAlert{e, at, c.GetClearedAt().AsTime()}
	cond := conditionOf(c.GetMetric(), c.GetSeverity(), c.GetWindow())
	byCondition := h.open[c.GetPatientId()]
	if o, ok := byCondition[cond]; ok && o.alert.GetAlertId() == c.GetAlertId() {
		delete(byCondition, cond)
		if len(byCondition) == 0 {
			delete(h.open, c.GetPatientId())
		}
		if h.lastClear[c.GetPatientId()] == nil {
			h.lastClear[c.GetPatientId()] = map[condition]conditionClear{}
		}
		h.recordClear(c.GetPatientId(), cond, o, c.GetClearedAt().AsTime(), at)
	}
	if live {
		h.publish(e)
	}
	return true
}

// pruneOpen drops conditions with no alert within the lookback, and the
// clears from before it.
func (h *hub) pruneOpen() {
	now := h.now()
	h.alertsMu.Lock()
	defer h.alertsMu.Unlock()
	for patient, byCondition := range h.open {
		for cond, o := range byCondition {
			if now.Sub(o.at) > h.lookback {
				delete(byCondition, cond)
			}
		}
		if len(byCondition) == 0 {
			delete(h.open, patient)
		}
	}
	for id, cl := range h.closed {
		if now.Sub(cl.at) > h.lookback {
			delete(h.closed, id)
		}
	}
	for patient, byCondition := range h.lastClear {
		for cond, lc := range byCondition {
			if now.Sub(lc.at) > h.lookback {
				delete(byCondition, cond)
			}
		}
		if len(byCondition) == 0 {
			delete(h.lastClear, patient)
		}
	}
}

// openAlerts returns the patients' open conditions' latest alerts, by
// patient, metric, severity and window. The caller holds alertsMu.
func (h *hub) openAlerts(patientIDs []string) []*pulsesyncv1.Alert {
	now := h.now()
	var out []*pulsesyncv1.Alert
	for _, id := range patientIDs {
		byCondition := h.open[id]
		conds := make([]condition, 0, len(byCondition))
		for cond, o := range byCondition {
			if now.Sub(o.at) <= h.lookback {
				conds = append(conds, cond)
			}
		}
		slices.SortFunc(conds, func(a, b condition) int {
			return cmp.Or(cmp.Compare(a.metric, b.metric), cmp.Compare(a.severity, b.severity), cmp.Compare(a.window, b.window))
		})
		for _, cond := range conds {
			out = append(out, byCondition[cond].alert)
		}
	}
	return out
}

// acknowledge queues the ack to an auth or subscribe request: the patients s
// covers and their open conditions, in as many parts as it takes. With
// apply, it then makes s the connection's subscriptions, so their events are
// queued after the ack. Walking the directory for s's wards is done before
// taking alertsMu, which holds up every alert and clear.
func (h *hub) acknowledge(c *liveConn, s *pulsesyncv1.LiveSubscribe, apply bool) error {
	ids := h.patientsFor(s)
	h.alertsMu.Lock()
	defer h.alertsMu.Unlock()
	parts, err := ackParts(ids, h.openAlerts(ids))
	if err != nil {
		return err
	}
	for _, b := range parts {
		// A full queue closes the connection; there's nothing more to do here.
		if !c.send(b) {
			break
		}
	}
	if apply {
		c.subscribe(s)
	}
	return nil
}

// add adds uid's connection c, unless uid has maxUserConnections already.
// Then it closes uid's oldest instead, if that hasn't answered a ping for a
// ping interval: a connection gone without a close (a dropped network)
// lingers until a ping fails, and mustn't keep its user out. A live one is
// never closed for a newer one, so a stolen token can't end a user's feed.
func (h *hub) add(c *liveConn, uid string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	u := h.user(uid)
	if len(u.conns) >= maxUserConnections {
		oldest := u.conns[0]
		if h.now().Sub(time.Unix(0, oldest.alive.Load())) <= pingInterval+writeTimeout {
			return false
		}
		oldest.close(closeReason{closeSuperseded, "superseded by a newer connection", "superseded"})
		u.conns = slices.Delete(u.conns, 0, 1)
	}
	u.conns = append(u.conns, c)
	h.conns[c] = struct{}{}
	h.m.liveConnections.Inc()
	return true
}

func (h *hub) remove(c *liveConn, uid string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.conns, c)
	if u := h.users[uid]; u != nil {
		u.conns = slices.DeleteFunc(u.conns, func(o *liveConn) bool { return o == c })
	}
	h.m.liveConnections.Dec()
}

// allowAck takes a token from uid's bucket as of now, if there's one.
func (h *hub) allowAck(uid string, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.user(uid).acks.allow(now)
}

// user returns uid's entry, creating it. A user with no connections left is
// dropped once their bucket has refilled (see pruneUsers). The caller holds
// mu.
func (h *hub) user(uid string) *liveUser {
	u := h.users[uid]
	if u == nil {
		u = &liveUser{acks: newAckLimiter(h.now(), userAckRate, userAckBurst)}
		h.users[uid] = u
	}
	return u
}

// pruneUsers drops users with no connections whose buckets have refilled.
func (h *hub) pruneUsers() {
	now := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	for uid, u := range h.users {
		if len(u.conns) == 0 && u.acks.full(now) {
			delete(h.users, uid)
		}
	}
}

// publish sends e to every connection subscribed to its patient, directly
// or through the patient's ward.
func (h *hub) publish(e liveEvent) {
	ward := h.dir.Load().patientToWard[e.patientID]
	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.conns {
		if c.wants(e.patientID, ward) && c.send(e.data) {
			h.m.liveEvents.WithLabelValues(e.kind).Inc()
		}
	}
}

// closeAll closes every connection, at shutdown.
func (h *hub) closeAll(r closeReason) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.conns {
		c.close(r)
	}
}

// patientsFor lists the patients a subscription currently covers.
func (h *hub) patientsFor(s *pulsesyncv1.LiveSubscribe) []string {
	ids := slices.Clone(s.GetPatientIds())
	if len(s.GetWards()) > 0 {
		for patient, ward := range h.dir.Load().patientToWard {
			if slices.Contains(s.GetWards(), ward) {
				ids = append(ids, patient)
			}
		}
	}
	slices.Sort(ids)
	return slices.Compact(ids)
}

// feed turns Kafka records into live events. It's run with two clients: one
// for telemetry and device status from the newest record, one for alerts
// and clears from the lookback (see Run).
type feed struct {
	hub     *hub
	maxSkew time.Duration
	// key, if set, checks alerts' signatures: only alerts the workers
	// signed are sent (#39).
	key alertsig.Key
	now func() time.Time
	m   *metrics
	log *slog.Logger

	// alerts already sent, by alert_id, and when; only the goroutine
	// consuming the alerts topic uses it, as it does replay.
	alerts map[string]time.Time
	pruned time.Time
	// replay, if set, tracks reading the alerts and clears published before
	// the API started. Those only rebuild the open conditions; clients
	// aren't sent them.
	replay *replay
}

// replay tracks the feed reading every alert and clear published before the
// API started, from the lookback on (see startFeed).
type replay struct {
	// ends is each partition's end offset at startup: records from it on
	// are live.
	ends map[string]map[int32]int64
	// last is the offset of each partition's last record to read; a
	// partition is deleted once it's read.
	last map[string]map[int32]int64
	done chan struct{}
}

// newReplay tracks reading each partition from its offset in starts up to
// its end offset in ends.
func newReplay(starts, ends kadm.ListedOffsets) *replay {
	r := &replay{ends: map[string]map[int32]int64{}, last: map[string]map[int32]int64{}, done: make(chan struct{})}
	ends.Each(func(end kadm.ListedOffset) {
		if r.ends[end.Topic] == nil {
			r.ends[end.Topic] = map[int32]int64{}
		}
		r.ends[end.Topic][end.Partition] = end.Offset
		if s, ok := starts.Lookup(end.Topic, end.Partition); ok && s.Offset >= end.Offset {
			return // nothing to read
		}
		if r.last[end.Topic] == nil {
			r.last[end.Topic] = map[int32]int64{}
		}
		r.last[end.Topic][end.Partition] = end.Offset - 1
	})
	r.check()
	return r
}

// saw notes that the feed has handled rec. It relies on every offset up to
// the end holding a record, so it would wait forever on a transaction's
// control records; the workers don't produce in transactions.
func (r *replay) saw(rec *kgo.Record) {
	last, ok := r.last[rec.Topic][rec.Partition]
	if !ok || rec.Offset < last {
		return
	}
	delete(r.last[rec.Topic], rec.Partition)
	if len(r.last[rec.Topic]) == 0 {
		delete(r.last, rec.Topic)
	}
	r.check()
}

func (r *replay) check() {
	if len(r.last) == 0 {
		select {
		case <-r.done:
		default:
			close(r.done)
		}
	}
}

func newFeed(h *hub, maxSkew time.Duration, m *metrics, log *slog.Logger) *feed {
	return &feed{hub: h, maxSkew: maxSkew, now: time.Now, m: m, log: log, alerts: map[string]time.Time{}}
}

// run consumes until ctx is cancelled or the client is closed.
func (f *feed) run(ctx context.Context, kafka *kgo.Client) {
	for {
		fetches := kafka.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			f.log.Warn("fetch failed", slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
		})
		fetches.EachRecord(f.handle)
	}
}

func (f *feed) handle(r *kgo.Record) {
	if f.replay != nil && (r.Topic == alertsTopic || r.Topic == clearsTopic) {
		defer f.replay.saw(r)
	}
	var ev *pulsesyncv1.LiveEvent
	var patientID string
	now := f.now()
	switch r.Topic {
	case telemetryTopic:
		frame, reason := telemetry.Decode(r.Value, now, f.maxSkew, maxFrameAge)
		if reason != "" {
			f.m.liveInvalid.WithLabelValues(r.Topic, reason).Inc()
			return
		}
		f.m.liveDelay.Observe(now.Sub(frame.GetIngestedAt().AsTime()).Seconds())
		patientID = frame.GetPatientId()
		ev = &pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_Telemetry{Telemetry: frame}}
	case alertsTopic:
		var a pulsesyncv1.Alert
		if err := proto.Unmarshal(r.Value, &a); err != nil || a.GetAlertId() == "" || a.GetPatientId() == "" {
			f.m.liveInvalid.WithLabelValues(r.Topic, "malformed").Inc()
			return
		}
		if f.key != nil && !f.key.Verify(&a) {
			f.m.liveInvalid.WithLabelValues(r.Topic, "bad_signature").Inc()
			return
		}
		// The signature is between the workers and their consumers, not
		// for clients.
		a.Mac = nil
		if f.seen(a.GetAlertId(), now) {
			f.m.liveDuplicates.Inc()
			return
		}
		e, ok := f.encode(r.Topic, a.GetPatientId(), &pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_Alert{Alert: &a}})
		if ok {
			at, live := f.at(r, now)
			// The hub and clients keep the alert detected latest (#107), by
			// the workers' clocks: one running fast outranks later alerts,
			// on both. Counted, so it shows.
			if d := detectedTime(&a); d.After(now.Add(f.maxSkew)) {
				f.m.liveFutureAlerts.Inc()
				f.log.Warn("alert detected in the future; is a worker's clock fast?",
					slog.String("alert_id", a.GetAlertId()), slog.Duration("ahead", d.Sub(now)))
			}
			f.hub.alerted(&a, at, e, live)
		}
		return
	case clearsTopic:
		var c pulsesyncv1.AlertCleared
		if err := proto.Unmarshal(r.Value, &c); err != nil || c.GetAlertId() == "" || c.GetPatientId() == "" {
			f.m.liveInvalid.WithLabelValues(r.Topic, "malformed").Inc()
			return
		}
		e, ok := f.encode(r.Topic, c.GetPatientId(), &pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_AlertCleared{AlertCleared: &c}})
		if !ok {
			return
		}
		if at, live := f.at(r, now); !f.hub.cleared(&c, at, e, live) {
			// A repeated clear (a retried close): nothing to tell clients.
			f.m.liveInvalid.WithLabelValues(r.Topic, "repeated").Inc()
		}
		return
	case deviceStatusTopic:
		var s pulsesyncv1.DeviceStatus
		if err := proto.Unmarshal(r.Value, &s); err != nil || s.GetDeviceId() == "" {
			f.m.liveInvalid.WithLabelValues(r.Topic, "malformed").Inc()
			return
		}
		var ok bool
		if patientID, ok = f.hub.dir.Load().deviceToPatient[s.GetDeviceId()]; !ok {
			f.m.liveInvalid.WithLabelValues(r.Topic, "unknown_device").Inc()
			return
		}
		ev = &pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_DeviceStatus{DeviceStatus: &s}}
	default:
		return
	}
	if e, ok := f.encode(r.Topic, patientID, ev); ok {
		f.hub.publish(e)
	}
}

func (f *feed) encode(kind, patientID string, ev *pulsesyncv1.LiveEvent) (liveEvent, bool) {
	b, err := protojson.Marshal(ev)
	if err != nil {
		f.log.Error("encode live event", slog.Any("error", err))
		return liveEvent{}, false
	}
	return liveEvent{kind: kind, patientID: patientID, data: b}, true
}

// at returns when r was published, for the lookback, and whether it's to be
// sent to clients, not just recorded: it was published after the API
// started. That's decided by offset, not by the producer's clock; a live
// record is dated now, and an older one by its timestamp, but no later.
func (f *feed) at(r *kgo.Record, now time.Time) (time.Time, bool) {
	if f.replay == nil || r.Offset >= f.replay.ends[r.Topic][r.Partition] {
		return now, true
	}
	if r.Timestamp.After(now) {
		return now, false
	}
	return r.Timestamp, false
}

// seen reports whether an alert was already sent, and remembers it.
func (f *feed) seen(alertID string, now time.Time) bool {
	if now.Sub(f.pruned) > time.Minute {
		for id, at := range f.alerts {
			if now.Sub(at) > alertMemory {
				delete(f.alerts, id)
			}
		}
		f.hub.pruneOpen()
		f.hub.pruneUsers()
		f.pruned = now
	}
	if at, ok := f.alerts[alertID]; ok && now.Sub(at) <= alertMemory {
		return true
	}
	f.alerts[alertID] = now
	return false
}

// live serves the live feed: GET /v1/live, upgraded to a WebSocket. See
// schemas/pulsesync/v1/live.proto and api/openapi.yaml for the protocol.
type live struct {
	hub     *hub
	auth    *authenticator
	origins []string
	// authTimeout is how long a new connection has to authenticate.
	authTimeout time.Duration
	// closeTimeout bounds closing a connection.
	closeTimeout time.Duration
	// done is closed at shutdown.
	done <-chan struct{}
	// conns tracks open connections, which the HTTP server doesn't once
	// they're hijacked, so shutdown can wait for them to close.
	conns sync.WaitGroup
	m     *metrics
	log   *slog.Logger
}

// wait waits until every connection has closed, or ctx is done.
func (l *live) wait(ctx context.Context) error {
	closed := make(chan struct{})
	go func() {
		l.conns.Wait()
		close(closed)
	}()
	select {
	case <-closed:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("api: live connections still open at shutdown: %w", ctx.Err())
	}
}

func (l *live) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Counted before Accept hijacks the connection: until then the HTTP
	// server tracks the request, so Shutdown (and then wait) can't have
	// returned before the count goes up.
	l.conns.Add(1)
	defer l.conns.Done()
	hw := &hijackRecorder{ResponseWriter: w}
	ws, err := websocket.Accept(hw, r, &websocket.AcceptOptions{OriginPatterns: l.origins})
	if err != nil {
		return // Accept has replied
	}
	// serve's reader enforces maxLiveMessage itself: the library's limit
	// closes the connection from inside Read, before serve can write the
	// replies already queued (#125).
	ws.SetReadLimit(-1)
	// Cancelling a pending read drops the connection without a close code,
	// so close the connection first.
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	reason := l.serve(ctx, ws)
	l.m.liveClosed.WithLabelValues(reason.metric).Inc()
	// The library's close handshake reads off the rest of the client's
	// frame with no deadline of its own, so a client trickling in a huge
	// one would hold the connection forever (#129).
	_ = hw.conn.SetDeadline(time.Now().Add(cmp.Or(l.closeTimeout, liveCloseTimeout)))
	_ = ws.Close(reason.code, reason.reason)
}

// hijackRecorder keeps the connection websocket.Accept hijacks, which net/http
// no longer gives deadlines. It always offers Hijack, so a ResponseWriter that
// can't hijack (HTTP/2) fails after Accept's 101 rather than with its 501; the
// API serves only HTTP/1.1.
type hijackRecorder struct {
	http.ResponseWriter
	conn net.Conn
}

func (h *hijackRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, brw, err := http.NewResponseController(h.ResponseWriter).Hijack()
	h.conn = conn
	return conn, brw, err
}

func (h *hijackRecorder) Unwrap() http.ResponseWriter { return h.ResponseWriter }

// liveUnmarshal ignores fields it doesn't know, so a client built from a
// newer live.proto still works.
var liveUnmarshal = protojson.UnmarshalOptions{DiscardUnknown: true}

// serve runs one connection until it should close, and returns why. The
// caller closes the connection, then cancels ctx.
func (l *live) serve(ctx context.Context, ws *websocket.Conn) (reason closeReason) {
	c := newLiveConn()
	// Deferred first, so it runs after the connection has left the hub and
	// no more events are queued.
	defer func() {
		if reason.refusesRequest() {
			reason = l.refuse(ctx, ws, c, reason)
		}
	}()

	// Read in the background, so the writer below can close the connection
	// for any reason while a read is pending.
	reqs := make(chan *pulsesyncv1.LiveRequest)
	readErr := make(chan closeReason, 1)
	go func() {
		for {
			typ, r, err := ws.Reader(ctx)
			var b []byte
			if err == nil {
				b, err = io.ReadAll(io.LimitReader(r, maxLiveMessage+1))
			}
			if err != nil {
				readErr <- closeReason{websocket.StatusNormalClosure, "", "client"}
				return
			}
			if len(b) > maxLiveMessage {
				readErr <- closeReason{websocket.StatusMessageTooBig, fmt.Sprintf("messages may be at most %d bytes", maxLiveMessage), "too_big"}
				return
			}
			var req pulsesyncv1.LiveRequest
			if typ != websocket.MessageText || liveUnmarshal.Unmarshal(b, &req) != nil || req.GetRequest() == nil {
				readErr <- closeReason{closeBadRequest, "expected a LiveRequest as protojson", "bad_request"}
				return
			}
			select {
			case reqs <- &req:
			case <-ctx.Done():
				return
			}
		}
	}()

	authDeadline := time.NewTimer(l.authTimeout)
	defer authDeadline.Stop()
	var p principal
	var expiry *time.Timer
	var expired <-chan time.Time
	defer func() {
		if expiry != nil {
			expiry.Stop()
		}
	}()
	ping := time.NewTicker(pingInterval)
	defer ping.Stop()
	limiter := newAckLimiter(time.Now(), ackRate, ackBurst)
	defer func() {
		if p.uid != "" {
			l.hub.remove(c, p.uid)
		}
	}()

	for {
		select {
		case <-l.done:
			return closeShutdown
		case r := <-readErr:
			return r
		case r := <-c.kill:
			return r
		case <-authDeadline.C:
			if p.uid == "" {
				return closeReason{closeAuthTimeout, "send auth first", "auth_timeout"}
			}
		case <-expired:
			return closeReason{closeUnauthenticated, "token expired; reconnect", "expired"}
		case <-ping.C:
			if p.uid != "" {
				if _, ok := l.auth.staff.roleOf(p.uid); !ok {
					return closeReason{closeForbidden, "not allowed", "not_staff"}
				}
			}
			pctx, cancel := context.WithTimeout(ctx, writeTimeout)
			err := ws.Ping(pctx)
			cancel()
			if err != nil {
				return closeReason{websocket.StatusGoingAway, "", "ping_failed"}
			}
			c.alive.Store(time.Now().UnixNano())
		case b := <-c.out:
			wctx, cancel := context.WithTimeout(ctx, writeTimeout)
			err := ws.Write(wctx, websocket.MessageText, b)
			cancel()
			if err != nil {
				return closeReason{websocket.StatusGoingAway, "", "write_failed"}
			}
		case req := <-reqs:
			if !limiter.allow(time.Now()) {
				return closeReason{closeTooManyRequests, "too many auth or subscribe requests", "rate_limited"}
			}
			if a := req.GetAuth(); a != nil {
				np, err := l.auth.authenticate(ctx, a.GetToken())
				switch {
				case errors.Is(err, errKeysUnavailable):
					return closeReason{websocket.StatusTryAgainLater, "can't check tokens right now", "keys_unavailable"}
				case errors.Is(err, errForbidden):
					return closeReason{closeForbidden, "not allowed", "not_staff"}
				case err != nil:
					return closeReason{closeUnauthenticated, "invalid or expired token", "invalid_token"}
				case p.uid != "" && np.uid != p.uid:
					return closeReason{closeBadRequest, "a connection can't change user", "bad_request"}
				}
				// Checked before adding the connection, so a refused one
				// can't close another of the user's.
				if !l.hub.allowAck(np.uid, time.Now()) {
					return closeReason{closeTooManyRequests, "too many auth or subscribe requests", "rate_limited"}
				}
				if p.uid == "" && !l.hub.add(c, np.uid) {
					return closeReason{closeTooManyRequests, "too many live connections for this user", "too_many_connections"}
				}
				p = np
				if expiry != nil {
					expiry.Stop()
				}
				// The verifier accepts a token until tokenLeeway past its
				// expiry; so does the feed.
				expiry = time.NewTimer(time.Until(p.expires.Add(tokenLeeway)))
				expired = expiry.C
				if err := l.hub.acknowledge(c, c.current(), false); err != nil {
					return closeReason{websocket.StatusInternalError, "", "write_failed"}
				}
				continue
			}
			if p.uid == "" {
				return closeReason{closeUnauthenticated, "send auth first", "unauthenticated"}
			}
			s := req.GetSubscribe()
			if !validSubscription(s) {
				return closeReason{closeBadRequest, "too many or invalid patient IDs or wards", "bad_request"}
			}
			if !l.hub.allowAck(p.uid, time.Now()) {
				return closeReason{closeTooManyRequests, "too many auth or subscribe requests", "rate_limited"}
			}
			if err := l.hub.acknowledge(c, s, true); err != nil {
				return closeReason{websocket.StatusInternalError, "", "write_failed"}
			}
		}
	}
}

// refuse flushes c before closing it with r, a refused request's close. A
// close already decided for another reason wins, unflushed: the connection
// loop may have picked the refused request over it.
func (l *live) refuse(ctx context.Context, ws *websocket.Conn, c *liveConn, r closeReason) closeReason {
	select {
	case k := <-c.kill:
		return k
	case <-l.done:
		return closeShutdown
	default:
	}
	flush(ctx, ws, c, l.done)
	select {
	case <-l.done:
		// The flush was cut short and the connection with it.
		return closeShutdown
	default:
		return r
	}
}

// flush writes what's queued on c, within writeTimeout or until done is
// closed, so a refused request's close comes after the replies to the
// requests before it: the connection loop may have read the refused request
// before writing them (#125). A write that fails or is cut short closes the
// connection, so the client then gets no close code.
func flush(ctx context.Context, ws *websocket.Conn, c *liveConn, done <-chan struct{}) {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	go func() {
		select {
		case <-done:
			cancel()
		case <-ctx.Done():
		}
	}()
	for {
		select {
		case b := <-c.out:
			if ws.Write(ctx, websocket.MessageText, b) != nil {
				return
			}
		default:
			return
		}
	}
}

// current returns the connection's subscriptions as a LiveSubscribe.
func (c *liveConn) current() *pulsesyncv1.LiveSubscribe {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := &pulsesyncv1.LiveSubscribe{}
	for id := range c.patients {
		s.PatientIds = append(s.PatientIds, id)
	}
	for w := range c.wards {
		s.Wards = append(s.Wards, w)
	}
	return s
}

func subscribed(patientIDs []string, open []*pulsesyncv1.Alert, more bool) *pulsesyncv1.LiveEvent {
	return &pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_Subscribed{Subscribed: &pulsesyncv1.LiveSubscribed{PatientIds: patientIDs, OpenAlerts: open, More: more}}}
}

// ackParts encodes an ack as LiveSubscribed parts of at most maxAckMessage
// bytes, in order, every one but the last marked more. Patient IDs, then
// alerts, are packed into parts by their own encoded sizes, so the ack is
// encoded about twice whatever its size: this runs under alertsMu (#73).
func ackParts(patientIDs []string, open []*pulsesyncv1.Alert) ([][]byte, error) {
	// Room for the wrapper, and for the space protojson adds here and there
	// to keep its output from being relied on byte for byte.
	const budget = maxAckMessage - 1<<10
	n := len(patientIDs) + len(open)
	itemSize := func(i int) (int, error) {
		if i < len(patientIDs) {
			b, err := json.Marshal(patientIDs[i])
			return len(b) + 1, err
		}
		b, err := protojson.Marshal(open[i-len(patientIDs)])
		return len(b) + 1, err
	}
	// items returns patient IDs and alerts from item i to j.
	items := func(i, j int) ([]string, []*pulsesyncv1.Alert) {
		k := len(patientIDs)
		return patientIDs[min(i, k):min(j, k)], open[max(i, k)-k : max(j, k)-k]
	}
	var parts [][]byte
	start, size := 0, 0
	for i := range n {
		s, err := itemSize(i)
		if err != nil {
			return nil, err
		}
		if size+s > budget && i > start {
			ids, alerts := items(start, i)
			if parts, err = appendParts(parts, ids, alerts, true); err != nil {
				return nil, err
			}
			start, size = i, 0
		}
		size += s
	}
	ids, alerts := items(start, n)
	return appendParts(parts, ids, alerts, false)
}

// appendParts encodes a part of an ack and appends it to parts. Should it
// still be over maxAckMessage, it's split in half, patient IDs before
// alerts, until each fits; a single patient ID or alert is far smaller.
func appendParts(parts [][]byte, ids []string, open []*pulsesyncv1.Alert, more bool) ([][]byte, error) {
	b, err := protojson.Marshal(subscribed(ids, open, more))
	if err != nil {
		return nil, err
	}
	if len(b) <= maxAckMessage || len(ids)+len(open) <= 1 {
		return append(parts, b), nil
	}
	n := (len(ids) + len(open)) / 2
	if n <= len(ids) {
		if parts, err = appendParts(parts, ids[:n], nil, true); err != nil {
			return nil, err
		}
		return appendParts(parts, ids[n:], open, more)
	}
	if parts, err = appendParts(parts, ids, open[:n-len(ids)], true); err != nil {
		return nil, err
	}
	return appendParts(parts, nil, open[n-len(ids):], more)
}

// ackLimiter is a token bucket for auths and subscribes.
type ackLimiter struct {
	rate, burst float64
	tokens      float64
	last        time.Time
}

// newAckLimiter returns a full bucket of burst tokens, refilled at rate a
// second.
func newAckLimiter(now time.Time, rate, burst float64) *ackLimiter {
	return &ackLimiter{rate: rate, burst: burst, tokens: burst, last: now}
}

// allow takes a token as of now, if there's one.
func (l *ackLimiter) allow(now time.Time) bool {
	l.refill(now)
	if l.tokens < 1 {
		return false
	}
	l.tokens--
	return true
}

// full reports whether the bucket has refilled, as of now.
func (l *ackLimiter) full(now time.Time) bool {
	l.refill(now)
	return l.tokens >= l.burst
}

func (l *ackLimiter) refill(now time.Time) {
	l.tokens = min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
	l.last = now
}

func validSubscription(s *pulsesyncv1.LiveSubscribe) bool {
	if len(s.GetPatientIds()) > maxSubscribedPatients || len(s.GetWards()) > maxSubscribedWards {
		return false
	}
	for _, id := range append(slices.Clone(s.GetPatientIds()), s.GetWards()...) {
		if id == "" || len(id) > 128 {
			return false
		}
	}
	return true
}

// refreshDirectory reloads the hub's device and ward directory.
func (h *hub) refreshDirectory(ctx context.Context, s *store) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	d, err := s.directory(ctx)
	if err != nil {
		return err
	}
	h.dir.Store(d)
	return nil
}
