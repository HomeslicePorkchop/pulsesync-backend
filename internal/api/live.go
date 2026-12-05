package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	// maxLiveMessage bounds a client message.
	maxLiveMessage = 8 << 10
	// maxSubscribedPatients and maxSubscribedWards bound a LiveSubscribe.
	maxSubscribedPatients = 500
	maxSubscribedWards    = 20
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

// liveConn is one client's connection and subscriptions.
type liveConn struct {
	out  chan []byte
	kill chan closeReason

	mu       sync.Mutex
	patients map[string]bool
	wards    map[string]bool
}

func newLiveConn() *liveConn {
	return &liveConn{out: make(chan []byte, sendQueue), kill: make(chan closeReason, 1)}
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

// closedAlert is a cleared alert's clear event, when it was published, and
// when the workers closed the condition.
type closedAlert struct {
	e         liveEvent
	at        time.Time
	clearedAt time.Time
}

func newHub(m *metrics, lookback time.Duration) *hub {
	h := &hub{
		conns: map[*liveConn]struct{}{}, m: m, open: map[string]map[condition]openAlert{}, closed: map[string]closedAlert{},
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
		if o, ok := byCondition[cond]; ok && o.alert.GetHops().GetDetectedAt().AsTime().Before(cl.clearedAt) {
			delete(byCondition, cond)
			if len(byCondition) == 0 {
				delete(h.open, a.GetPatientId())
			}
		}
		if live {
			h.publish(e)
			h.publish(cl.e)
		}
		return
	}
	byCondition := h.open[a.GetPatientId()]
	if byCondition == nil {
		byCondition = map[condition]openAlert{}
		h.open[a.GetPatientId()] = byCondition
	}
	byCondition[conditionOf(a.GetMetric(), a.GetSeverity(), a.GetWindow())] = openAlert{a, at}
	if live {
		h.publish(e)
	}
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
// covers and their open conditions. With apply, it then makes s the
// connection's subscriptions, so their events are queued after the ack.
// Walking the directory for s's wards is done before taking alertsMu, which
// holds up every alert and clear.
func (h *hub) acknowledge(c *liveConn, s *pulsesyncv1.LiveSubscribe, apply bool) error {
	ids := h.patientsFor(s)
	h.alertsMu.Lock()
	defer h.alertsMu.Unlock()
	b, err := protojson.Marshal(subscribed(ids, h.openAlerts(ids)))
	if err != nil {
		return err
	}
	// A full queue closes the connection; there's nothing more to do here.
	c.send(b)
	if apply {
		c.subscribe(s)
	}
	return nil
}

func (h *hub) add(c *liveConn) {
	h.mu.Lock()
	h.conns[c] = struct{}{}
	h.mu.Unlock()
	h.m.liveConnections.Inc()
}

func (h *hub) remove(c *liveConn) {
	h.mu.Lock()
	delete(h.conns, c)
	h.mu.Unlock()
	h.m.liveConnections.Dec()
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
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{OriginPatterns: l.origins})
	if err != nil {
		return // Accept has replied
	}
	ws.SetReadLimit(maxLiveMessage)
	// Cancelling a pending read drops the connection without a close code,
	// so close the connection first.
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	reason := l.serve(ctx, ws)
	l.m.liveClosed.WithLabelValues(reason.metric).Inc()
	_ = ws.Close(reason.code, reason.reason)
}

// liveUnmarshal ignores fields it doesn't know, so a client built from a
// newer live.proto still works.
var liveUnmarshal = protojson.UnmarshalOptions{DiscardUnknown: true}

// serve runs one connection until it should close, and returns why. The
// caller closes the connection, then cancels ctx.
func (l *live) serve(ctx context.Context, ws *websocket.Conn) closeReason {
	c := newLiveConn()

	// Read in the background, so the writer below can close the connection
	// for any reason while a read is pending.
	reqs := make(chan *pulsesyncv1.LiveRequest)
	readErr := make(chan closeReason, 1)
	go func() {
		for {
			typ, b, err := ws.Read(ctx)
			if err != nil {
				readErr <- closeReason{websocket.StatusNormalClosure, "", "client"}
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
	defer func() {
		if p.uid != "" {
			l.hub.remove(c)
		}
	}()

	for {
		select {
		case <-l.done:
			return closeReason{websocket.StatusGoingAway, "server shutting down", "shutdown"}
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
		case b := <-c.out:
			wctx, cancel := context.WithTimeout(ctx, writeTimeout)
			err := ws.Write(wctx, websocket.MessageText, b)
			cancel()
			if err != nil {
				return closeReason{websocket.StatusGoingAway, "", "write_failed"}
			}
		case req := <-reqs:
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
				if p.uid == "" {
					l.hub.add(c)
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
			if err := l.hub.acknowledge(c, s, true); err != nil {
				return closeReason{websocket.StatusInternalError, "", "write_failed"}
			}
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

func subscribed(patientIDs []string, open []*pulsesyncv1.Alert) *pulsesyncv1.LiveEvent {
	return &pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_Subscribed{Subscribed: &pulsesyncv1.LiveSubscribed{PatientIds: patientIDs, OpenAlerts: open}}}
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
