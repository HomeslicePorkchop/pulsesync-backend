package api

import (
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
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/telemetry"
)

// Topics the live feed forwards.
const (
	telemetryTopic    = "telemetry"
	alertsTopic       = "alerts"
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

// hub routes events from Kafka to the connections subscribed to them.
type hub struct {
	mu    sync.RWMutex
	conns map[*liveConn]struct{}
	dir   atomic.Pointer[directory]
	m     *metrics
}

func newHub(m *metrics) *hub {
	h := &hub{conns: map[*liveConn]struct{}{}, m: m}
	h.dir.Store(&directory{})
	return h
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

// feed turns Kafka records into live events.
type feed struct {
	hub     *hub
	maxSkew time.Duration
	now     func() time.Time
	m       *metrics
	log     *slog.Logger

	// alerts already sent, by alert_id, and when; only the consumer
	// goroutine uses it.
	alerts map[string]time.Time
	pruned time.Time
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
		if f.seen(a.GetAlertId(), now) {
			f.m.liveDuplicates.Inc()
			return
		}
		patientID = a.GetPatientId()
		ev = &pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_Alert{Alert: &a}}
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
	b, err := protojson.Marshal(ev)
	if err != nil {
		f.log.Error("encode live event", slog.Any("error", err))
		return
	}
	f.hub.publish(liveEvent{kind: r.Topic, patientID: patientID, data: b})
}

// seen reports whether an alert was already sent, and remembers it.
func (f *feed) seen(alertID string, now time.Time) bool {
	if now.Sub(f.pruned) > time.Minute {
		for id, at := range f.alerts {
			if now.Sub(at) > alertMemory {
				delete(f.alerts, id)
			}
		}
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
	write := func(ev *pulsesyncv1.LiveEvent) error {
		b, err := protojson.Marshal(ev)
		if err != nil {
			return err
		}
		wctx, cancel := context.WithTimeout(ctx, writeTimeout)
		defer cancel()
		return ws.Write(wctx, websocket.MessageText, b)
	}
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
				if err := write(subscribed(l.hub.patientsFor(c.current()))); err != nil {
					return closeReason{websocket.StatusGoingAway, "", "write_failed"}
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
			c.subscribe(s)
			if err := write(subscribed(l.hub.patientsFor(s))); err != nil {
				return closeReason{websocket.StatusGoingAway, "", "write_failed"}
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

func subscribed(patientIDs []string) *pulsesyncv1.LiveEvent {
	return &pulsesyncv1.LiveEvent{Event: &pulsesyncv1.LiveEvent_Subscribed{Subscribed: &pulsesyncv1.LiveSubscribed{PatientIds: patientIDs}}}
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
