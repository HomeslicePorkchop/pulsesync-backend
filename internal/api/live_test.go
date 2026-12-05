package api

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

func testHub() *hub {
	h := newHub(newMetrics(), 7*time.Minute)
	h.dir.Store(&directory{
		deviceToPatient: map[string]string{"dev-1": "pat-1", "dev-2": "pat-2"},
		patientToWard:   map[string]string{"pat-2": "ICU", "pat-3": "Ward 5"},
	})
	return h
}

func liveFrame(patient string, seq uint32) *pulsesyncv1.TelemetryFrame {
	now := time.Now()
	return &pulsesyncv1.TelemetryFrame{
		DeviceId: "sim-dev-00001", PatientId: patient, Seq: seq, HeartRateBpm: proto.Float64(72),
		SentAt: timestamppb.New(now.Add(-time.Millisecond)), IngestedAt: timestamppb.New(now),
	}
}

func TestHubRoutesBySubscription(t *testing.T) {
	h := testHub()
	byPatient, byWard, none := newLiveConn(), newLiveConn(), newLiveConn()
	byPatient.subscribe(&pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}})
	byWard.subscribe(&pulsesyncv1.LiveSubscribe{Wards: []string{"ICU"}})
	for _, c := range []*liveConn{byPatient, byWard, none} {
		h.add(c, "uid-1")
	}
	for _, p := range []string{"pat-1", "pat-2", "pat-3", "pat-unknown"} {
		h.publish(liveEvent{kind: "telemetry", patientID: p, data: []byte(p)})
	}
	got := func(c *liveConn) (out []string) {
		for len(c.out) > 0 {
			out = append(out, string(<-c.out))
		}
		return out
	}
	if g := got(byPatient); !slices.Equal(g, []string{"pat-1"}) {
		t.Errorf("patient subscriber got %v, want pat-1's event", g)
	}
	if g := got(byWard); !slices.Equal(g, []string{"pat-2"}) {
		t.Errorf("ICU subscriber got %v, want pat-2's event", g)
	}
	if g := got(none); len(g) != 0 {
		t.Errorf("a connection with no subscriptions got %v", g)
	}
	if ids := h.patientsFor(&pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-9", "pat-2"}, Wards: []string{"ICU", "Ward 5"}}); !slices.Equal(ids, []string{"pat-2", "pat-3", "pat-9"}) {
		t.Errorf("patientsFor() = %v", ids)
	}
}

func TestSlowConnectionIsClosed(t *testing.T) {
	h := testHub()
	slow := newLiveConn()
	slow.subscribe(&pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}})
	h.add(slow, "uid-1")
	for range sendQueue + 1 {
		h.publish(liveEvent{kind: "telemetry", patientID: "pat-1", data: []byte("x")})
	}
	select {
	case r := <-slow.kill:
		if r.code != websocket.StatusTryAgainLater {
			t.Errorf("closed with %d, want 1013", r.code)
		}
	default:
		t.Error("a connection with a full queue wasn't closed")
	}
}

func TestFeedForwardsRecords(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	c.subscribe(&pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}})
	h.add(c, "uid-1")
	f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
	enc := func(m proto.Message) []byte {
		b, err := proto.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	alert := &pulsesyncv1.Alert{AlertId: "a1", PatientId: "pat-1", Metric: pulsesyncv1.Metric_METRIC_SPO2}
	for _, r := range []*kgo.Record{
		{Topic: telemetryTopic, Value: enc(liveFrame("pat-1", 1))},
		{Topic: telemetryTopic, Value: []byte("not a frame")},
		{Topic: telemetryTopic, Value: enc(liveFrame("pat-2", 1))}, // not subscribed
		{Topic: alertsTopic, Value: enc(alert)},
		{Topic: alertsTopic, Value: enc(alert)}, // republished (#7)
		{Topic: deviceStatusTopic, Value: enc(&pulsesyncv1.DeviceStatus{DeviceId: "dev-1", State: pulsesyncv1.DeviceState_DEVICE_STATE_DISCONNECTED})},
		{Topic: deviceStatusTopic, Value: enc(&pulsesyncv1.DeviceStatus{DeviceId: "dev-9"})},
	} {
		f.handle(r)
	}
	var kinds []string
	for len(c.out) > 0 {
		var ev pulsesyncv1.LiveEvent
		if err := protojson.Unmarshal(<-c.out, &ev); err != nil {
			t.Fatal(err)
		}
		switch e := ev.GetEvent().(type) {
		case *pulsesyncv1.LiveEvent_Telemetry:
			kinds = append(kinds, "telemetry")
		case *pulsesyncv1.LiveEvent_Alert:
			kinds = append(kinds, "alert:"+e.Alert.GetAlertId())
		case *pulsesyncv1.LiveEvent_DeviceStatus:
			kinds = append(kinds, "status:"+e.DeviceStatus.GetDeviceId())
		}
	}
	if want := []string{"telemetry", "alert:a1", "status:dev-1"}; !slices.Equal(kinds, want) {
		t.Errorf("events = %v, want %v", kinds, want)
	}
	if testutil.ToFloat64(h.m.liveDuplicates) != 1 || testutil.ToFloat64(h.m.liveInvalid.WithLabelValues(telemetryTopic, "malformed")) != 1 ||
		testutil.ToFloat64(h.m.liveInvalid.WithLabelValues(deviceStatusTopic, "unknown_device")) != 1 {
		t.Error("the duplicate alert, malformed frame and unknown device should be counted")
	}
	// Remembered for alertMemory only.
	f.now = func() time.Time { return time.Now().Add(alertMemory + 2*time.Minute) }
	f.handle(&kgo.Record{Topic: alertsTopic, Value: enc(alert)})
	if len(c.out) != 1 || len(f.alerts) != 1 {
		t.Errorf("an alert_id was remembered past alertMemory (%d queued, %d remembered)", len(c.out), len(f.alerts))
	}
}

func TestFeedSendsOnlySignedAlertsWithoutTheirSignature(t *testing.T) {
	h := testHub()
	c := newLiveConn()
	c.subscribe(&pulsesyncv1.LiveSubscribe{PatientIds: []string{"pat-1"}})
	h.add(c, "uid-1")
	key := alertsig.NewKey(config.Secret(strings.Repeat("k", 32)))
	f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
	f.key = key
	enc := func(id string, sign func(*pulsesyncv1.Alert)) []byte {
		a := &pulsesyncv1.Alert{AlertId: id, PatientId: "pat-1", Metric: pulsesyncv1.Metric_METRIC_SPO2}
		sign(a)
		b, err := proto.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	for _, v := range [][]byte{
		enc("unsigned", func(*pulsesyncv1.Alert) {}),
		enc("forged", alertsig.NewKey(config.Secret(strings.Repeat("o", 32))).Sign),
		enc("changed", func(a *pulsesyncv1.Alert) { key.Sign(a); a.Value = 1 }),
		enc("signed", key.Sign),
	} {
		f.handle(&kgo.Record{Topic: alertsTopic, Value: v})
	}
	if len(c.out) != 1 {
		t.Fatalf("%d events queued, want only the signed alert's", len(c.out))
	}
	b := <-c.out
	var ev pulsesyncv1.LiveEvent
	if err := protojson.Unmarshal(b, &ev); err != nil || ev.GetAlert().GetAlertId() != "signed" {
		t.Fatalf("event = %v (%v), want the signed alert", &ev, err)
	}
	if strings.Contains(string(b), `"mac"`) {
		t.Errorf("the event sent to clients carries the signature: %s", b)
	}
	if n := testutil.ToFloat64(h.m.liveInvalid.WithLabelValues(alertsTopic, "bad_signature")); n != 3 {
		t.Errorf("bad_signature = %v, want the 3 unsigned or tampered alerts", n)
	}
	// What the hub keeps for open-alert snapshots has no signature either.
	for _, a := range h.openAlerts([]string{"pat-1"}) {
		if a.GetMac() != nil {
			t.Error("an open alert keeps its signature")
		}
	}
}

// liveServer serves the live feed with the test key and a staff list of
// uid-1 and uid-3, viewers.
func liveServer(t *testing.T) (*hub, string, chan struct{}) {
	t.Helper()
	h := testHub()
	done := make(chan struct{})
	l := &live{hub: h, auth: testAuth(fixedStaff{"uid-1": viewer, "uid-3": viewer}), authTimeout: 300 * time.Millisecond, closeTimeout: time.Second, done: done, m: h.m, log: slog.New(slog.DiscardHandler)}
	srv := httptest.NewServer(l)
	t.Cleanup(srv.Close)
	return h, "ws" + strings.TrimPrefix(srv.URL, "http"), done
}

func dial(t *testing.T, url string) *websocket.Conn {
	t.Helper()
	ws, resp, err := websocket.Dial(t.Context(), url, nil)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ws.CloseNow() })
	return ws
}

func sendReq(t *testing.T, ws *websocket.Conn, req *pulsesyncv1.LiveRequest) {
	t.Helper()
	b, err := protojson.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	if err := ws.Write(t.Context(), websocket.MessageText, b); err != nil {
		t.Fatal(err)
	}
}

func authReq(token string) *pulsesyncv1.LiveRequest {
	return &pulsesyncv1.LiveRequest{Request: &pulsesyncv1.LiveRequest_Auth{Auth: &pulsesyncv1.LiveAuth{Token: token}}}
}

func subscribeReq(patients []string, wards []string) *pulsesyncv1.LiveRequest {
	return &pulsesyncv1.LiveRequest{Request: &pulsesyncv1.LiveRequest_Subscribe{Subscribe: &pulsesyncv1.LiveSubscribe{PatientIds: patients, Wards: wards}}}
}

func readEvent(t *testing.T, ws *websocket.Conn) *pulsesyncv1.LiveEvent {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, b, err := ws.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var ev pulsesyncv1.LiveEvent
	if err := protojson.Unmarshal(b, &ev); err != nil {
		t.Fatal(err)
	}
	return &ev
}

// closedWith waits for the server to close ws and returns the close code.
func closedWith(t *testing.T, ws *websocket.Conn) websocket.StatusCode {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		if _, _, err := ws.Read(ctx); err != nil {
			return websocket.CloseStatus(err)
		}
	}
}

func TestLiveRefusesBadClients(t *testing.T) {
	_, url, _ := liveServer(t)
	now := time.Now()
	for name, tc := range map[string]struct {
		send []*pulsesyncv1.LiveRequest
		raw  string
		want websocket.StatusCode
	}{
		"no auth in time":       {want: closeAuthTimeout},
		"bad token":             {send: []*pulsesyncv1.LiveRequest{authReq("nope")}, want: closeUnauthenticated},
		"not staff":             {send: []*pulsesyncv1.LiveRequest{authReq(mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["sub"] = "uid-2" }))}, want: closeForbidden},
		"subscribe before auth": {send: []*pulsesyncv1.LiveRequest{subscribeReq([]string{"pat-1"}, nil)}, want: closeUnauthenticated},
		"not a LiveRequest":     {raw: `{"hello": 1}`, want: closeBadRequest},
		"too many patients":     {send: []*pulsesyncv1.LiveRequest{authReq(mint(t, now, nil)), subscribeReq(make([]string, maxSubscribedPatients+1), nil)}, want: closeBadRequest},
		"another user's token":  {send: []*pulsesyncv1.LiveRequest{authReq(mint(t, now, nil)), authReq(mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["sub"] = "uid-3" }))}, want: closeBadRequest},
		"oversized message":     {raw: `{"auth": {"token": "` + strings.Repeat("a", maxLiveMessage) + `"}}`, want: websocket.StatusMessageTooBig},
	} {
		t.Run(name, func(t *testing.T) {
			ws := dial(t, url)
			for _, req := range tc.send {
				sendReq(t, ws, req)
			}
			if tc.raw != "" {
				_ = ws.Write(t.Context(), websocket.MessageText, []byte(tc.raw))
			}
			if got := closedWith(t, ws); got != tc.want {
				t.Errorf("closed with %d, want %d", got, tc.want)
			}
		})
	}
}

// A refused request's close comes after the replies already queued, so the
// client can tell which request was refused (#125).
func TestLiveRepliesBeforeRefusingARequest(t *testing.T) {
	token := func(uid string) string {
		return mint(t, time.Now(), func(c jwt.MapClaims, _ *jwt.Token) { c["sub"] = uid })
	}
	for name, tc := range map[string]struct {
		// valid is how many valid subscribes go before the refused request,
		// which send makes for the connection's user and other, the other
		// staff member.
		valid int
		send  func(other string) *pulsesyncv1.LiveRequest
		raw   string
		want  websocket.StatusCode
	}{
		"invalid subscribe": {valid: 1, want: closeBadRequest, send: func(string) *pulsesyncv1.LiveRequest {
			return subscribeReq(make([]string, maxSubscribedPatients+1), nil)
		}},
		"another user's token": {valid: 1, want: closeBadRequest, send: func(other string) *pulsesyncv1.LiveRequest {
			return authReq(token(other))
		}},
		"not a LiveRequest": {valid: 1, raw: `{`, want: closeBadRequest},
		"oversized message": {valid: 1, raw: `{"auth": {"token": "` + strings.Repeat("a", maxLiveMessage) + `"}}`, want: websocket.StatusMessageTooBig},
		// The auth and these use up the connection's ackBurst.
		"over the limit": {valid: ackBurst - 1, want: closeTooManyRequests, send: func(string) *pulsesyncv1.LiveRequest {
			return subscribeReq([]string{"pat-1"}, nil)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			_, url, _ := liveServer(t)
			// The connection loop picks between a queued reply and the next
			// request at random, so try it enough times to catch it dropping
			// a reply. Two users, each within their userAckBurst.
			for i := range 14 {
				uid, other := "uid-1", "uid-3"
				if i%2 == 1 {
					uid, other = other, uid
				}
				ws := dial(t, url)
				sendReq(t, ws, authReq(token(uid)))
				readEvent(t, ws)
				for range tc.valid {
					sendReq(t, ws, subscribeReq([]string{"pat-1"}, nil))
				}
				if tc.send != nil {
					sendReq(t, ws, tc.send(other))
				} else if err := ws.Write(t.Context(), websocket.MessageText, []byte(tc.raw)); err != nil {
					t.Fatal(err)
				}
				for j := range tc.valid {
					ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
					_, b, err := ws.Read(ctx)
					cancel()
					if err != nil {
						t.Fatalf("try %d: got %v before valid subscribe %d's reply", i, err, j+1)
					}
					var ev pulsesyncv1.LiveEvent
					if err := protojson.Unmarshal(b, &ev); err != nil || !slices.Equal(ev.GetSubscribed().GetPatientIds(), []string{"pat-1"}) {
						t.Fatalf("try %d: got %s, want valid subscribe %d's reply", i, b, j+1)
					}
				}
				if got := closedWith(t, ws); got != tc.want {
					t.Fatalf("try %d: closed with %d, want %d", i, got, tc.want)
				}
			}
		})
	}
}

// Events queued before a too-big message are written before the 1009 close.
// The library's own read limit would close from the reader, unflushed, while
// the writer waits for the client to read: the events (16 MB) are far more
// than loopback socket buffers hold (a few MB each way by default).
func TestLiveWritesQueuedEventsBeforeATooBigClose(t *testing.T) {
	h, url, _ := liveServer(t)
	ws := dial(t, url)
	ws.SetReadLimit(-1)
	sendReq(t, ws, authReq(mint(t, time.Now(), nil)))
	readEvent(t, ws)
	sendReq(t, ws, subscribeReq([]string{"pat-1"}, nil))
	readEvent(t, ws)
	const queued = sendQueue - 6
	event := []byte(strings.Repeat(" ", 64<<10))
	for range queued {
		h.publish(liveEvent{kind: "telemetry", patientID: "pat-1", data: event})
	}
	if err := ws.Write(t.Context(), websocket.MessageText, []byte(strings.Repeat(" ", 2*maxLiveMessage))); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for n := 0; ; n++ {
		if _, _, err := ws.Read(ctx); err != nil {
			if got := websocket.CloseStatus(err); n != queued || got != websocket.StatusMessageTooBig {
				t.Errorf("got %d of %d queued events, then %d, want them all, then 1009", n, queued, got)
			}
			return
		}
	}
}

// A message of exactly maxLiveMessage bytes is read; one byte more is
// refused with 1009.
func TestLiveReadsMessagesUpToTheLimit(t *testing.T) {
	_, url, _ := liveServer(t)
	ws := dial(t, url)
	sendReq(t, ws, authReq(mint(t, time.Now(), nil)))
	readEvent(t, ws)
	req := `{"subscribe": {"patientIds": ["pat-1"]}}`
	req += strings.Repeat(" ", maxLiveMessage-len(req))
	if err := ws.Write(t.Context(), websocket.MessageText, []byte(req)); err != nil {
		t.Fatal(err)
	}
	if ev := readEvent(t, ws); !slices.Equal(ev.GetSubscribed().GetPatientIds(), []string{"pat-1"}) {
		t.Fatalf("after a %d-byte subscribe got %v, want its reply", len(req), ev)
	}
	if err := ws.Write(t.Context(), websocket.MessageText, []byte(req+" ")); err != nil {
		t.Fatal(err)
	}
	if got := closedWith(t, ws); got != websocket.StatusMessageTooBig {
		t.Errorf("after a %d-byte message closed with %d, want 1009", len(req)+1, got)
	}
}

// A close decided for another reason before a refused request's wins, and
// nothing is flushed for it.
func TestRefuseKeepsAnEarlierClose(t *testing.T) {
	refused := closeReason{closeBadRequest, "bad", "bad_request"}
	slow := closeReason{websocket.StatusTryAgainLater, "too slow; reconnect", "slow"}

	l := &live{done: make(chan struct{})}
	c := newLiveConn()
	c.out <- []byte("queued")
	c.close(slow)
	if got := l.refuse(t.Context(), nil, c, refused); got != slow {
		t.Errorf("with a slow close pending, refuse() = %v, want %v", got, slow)
	}

	done := make(chan struct{})
	close(done)
	l = &live{done: done}
	if got := l.refuse(t.Context(), nil, c, refused); got.code != websocket.StatusGoingAway {
		t.Errorf("at shutdown, refuse() = %v, want 1001", got)
	}
	if len(c.out) != 1 {
		t.Errorf("refuse() wrote %d queued messages, want none", 1-len(c.out))
	}
}

func TestLiveLimitsAuthsAndSubscribes(t *testing.T) {
	h, url, _ := liveServer(t)
	ws := dial(t, url)
	sendReq(t, ws, authReq(mint(t, time.Now(), nil)))
	// Well past the burst, so a slow runner refilling a token or two can't
	// hide the limit.
	for range 2 * ackBurst {
		sendReq(t, ws, subscribeReq([]string{"pat-1"}, nil))
	}
	if got := closedWith(t, ws); got != closeTooManyRequests {
		t.Errorf("closed with %d, want 4429 after %d requests at once", got, 2*ackBurst+1)
	}
	if n := testutil.ToFloat64(h.m.liveClosed.WithLabelValues("rate_limited")); n != 1 {
		t.Errorf("api_live_closed_total{reason=\"rate_limited\"} = %v, want 1", n)
	}
}

func TestLiveStreamsSubscribedEvents(t *testing.T) {
	h, url, done := liveServer(t)
	ws := dial(t, url)
	// A field from a newer live.proto is ignored.
	if err := ws.Write(t.Context(), websocket.MessageText, []byte(`{"auth": {"token": "`+mint(t, time.Now(), nil)+`", "newer": 1}}`)); err != nil {
		t.Fatal(err)
	}
	if ev := readEvent(t, ws); ev.GetSubscribed() == nil || len(ev.GetSubscribed().GetPatientIds()) != 0 {
		t.Fatalf("after auth got %v, want an empty LiveSubscribed", ev)
	}
	sendReq(t, ws, subscribeReq([]string{"pat-1"}, []string{"ICU"}))
	if ev := readEvent(t, ws); !slices.Equal(ev.GetSubscribed().GetPatientIds(), []string{"pat-1", "pat-2"}) {
		t.Fatalf("after subscribe got %v, want pat-1 and pat-2 (in ICU)", ev)
	}
	f := newFeed(h, 5*time.Minute, h.m, slog.New(slog.DiscardHandler))
	for i, p := range []string{"pat-1", "pat-3", "pat-2"} {
		b, _ := proto.Marshal(liveFrame(p, uint32(i)))
		f.handle(&kgo.Record{Topic: telemetryTopic, Value: b})
	}
	for _, want := range []string{"pat-1", "pat-2"} {
		if got := readEvent(t, ws).GetTelemetry().GetPatientId(); got != want {
			t.Errorf("got a frame for %q, want %q (pat-3 isn't subscribed)", got, want)
		}
	}
	// Re-authenticating as the same user keeps the subscriptions.
	sendReq(t, ws, authReq(mint(t, time.Now(), nil)))
	if ev := readEvent(t, ws); !slices.Equal(ev.GetSubscribed().GetPatientIds(), []string{"pat-1", "pat-2"}) {
		t.Errorf("after re-auth got %v, want the same subscriptions", ev)
	}
	close(done)
	if got := closedWith(t, ws); got != websocket.StatusGoingAway {
		t.Errorf("at shutdown closed with %d, want 1001", got)
	}
}

func TestLiveClosesWhenTheTokenExpires(t *testing.T) {
	_, url, _ := liveServer(t)
	ws := dial(t, url)
	// Expired, but within the leeway for about another second (exp is in
	// whole seconds): accepted, then closed.
	sendReq(t, ws, authReq(mint(t, time.Now(), func(c jwt.MapClaims, _ *jwt.Token) {
		c["exp"] = time.Now().Add(-tokenLeeway + 1500*time.Millisecond).Unix()
	})))
	start := time.Now()
	if ev := readEvent(t, ws); ev.GetSubscribed() == nil {
		t.Fatalf("got %v, want the token accepted within the leeway", ev)
	}
	if got := closedWith(t, ws); got != closeUnauthenticated {
		t.Errorf("closed with %d, want 4401 when the token expired", got)
	}
	if d := time.Since(start); d < 200*time.Millisecond {
		t.Errorf("closed %s after auth, want the leeway honoured", d)
	}
}

// A client trickling in the rest of a huge frame can't hold a connection open
// after the server closes it: the close handshake gets closeTimeout (#129).
func TestLiveCloseIsBounded(t *testing.T) {
	_, url, _ := liveServer(t)
	host := strings.TrimPrefix(url, "ws://")
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "tcp", host)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if _, err := fmt.Fprintf(conn, "GET / HTTP/1.1\r\nHost: %s\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"+
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n", host); err != nil {
		t.Fatal(err)
	}
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("upgrade got %s", resp.Status)
	}
	// A text frame that says it's 1 GiB long, masked (with zeros) as a
	// client's must be, and more than a message's worth of it: the server
	// closes with 1009 and then reads off the rest.
	header := []byte{0x81, 0x80 | 127, 0, 0, 0, 0, 0x40, 0, 0, 0, 0, 0, 0, 0}
	if _, err := conn.Write(append(header, make([]byte, maxLiveMessage+1)...)); err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			time.Sleep(20 * time.Millisecond)
			if _, err := conn.Write([]byte{0}); err != nil {
				return
			}
		}
	}()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	// The server's close comes first: an unmasked close frame whose payload
	// starts with the code.
	frame := make([]byte, 4)
	if _, err := io.ReadFull(br, frame); err != nil {
		t.Fatalf("reading the close: %v", err)
	}
	if frame[0] != 0x88 || websocket.StatusCode(binary.BigEndian.Uint16(frame[2:])) != websocket.StatusMessageTooBig {
		t.Fatalf("got frame %x, want a 1009 close", frame)
	}
	if _, err := io.Copy(io.Discard, br); errors.Is(err, os.ErrDeadlineExceeded) {
		t.Error("the server still hadn't dropped the connection after 5 s")
	}
}

func TestLiveShutdownWaitsForConnections(t *testing.T) {
	h := testHub()
	done := make(chan struct{})
	l := &live{hub: h, auth: testAuth(fixedStaff{"uid-1": viewer}), authTimeout: time.Second, closeTimeout: time.Second, done: done, m: h.m, log: slog.New(slog.DiscardHandler)}
	srv := httptest.NewServer(l)
	t.Cleanup(srv.Close)
	ws := dial(t, "ws"+strings.TrimPrefix(srv.URL, "http"))
	sendReq(t, ws, authReq(mint(t, time.Now(), nil)))
	readEvent(t, ws)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := l.wait(ctx); err == nil {
		t.Fatal("wait returned with a connection open")
	}
	close(done)
	if got := closedWith(t, ws); got != websocket.StatusGoingAway {
		t.Errorf("closed with %d, want 1001", got)
	}
	ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := l.wait(ctx); err != nil {
		t.Errorf("after the connection closed: %v", err)
	}
}
