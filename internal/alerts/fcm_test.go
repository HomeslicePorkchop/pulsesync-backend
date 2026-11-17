package alerts

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/recipients"
)

var t0 = time.Date(2026, 11, 16, 9, 0, 0, 0, time.UTC)

func testAlert(id string, severity pulsesyncv1.Severity) *pulsesyncv1.Alert {
	return &pulsesyncv1.Alert{
		AlertId: id, PatientId: "pat-secret", Metric: pulsesyncv1.Metric_METRIC_SPO2,
		Value: 84, Threshold: 90, Severity: severity,
		Hops: &pulsesyncv1.HopTimestamps{
			SentAt: timestamppb.New(t0), IngestedAt: timestamppb.New(t0.Add(time.Millisecond)),
			ConsumedAt: timestamppb.New(t0.Add(3 * time.Millisecond)), DetectedAt: timestamppb.New(t0.Add(4 * time.Millisecond)),
			DispatchedAt: timestamppb.New(t0.Add(6 * time.Millisecond)),
		},
	}
}

// msgFor builds a's push, failing the test if it can't.
func msgFor(t *testing.T, a *pulsesyncv1.Alert) message {
	t.Helper()
	msg, err := newMessage(a)
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

// decodePush returns the data of an FCM request body, and its alert.
func decodePush(t *testing.T, body map[string]any) (map[string]string, *pulsesyncv1.Alert) {
	t.Helper()
	data := body["message"].(map[string]any)["data"].(map[string]string)
	b, err := base64.StdEncoding.DecodeString(data["alert"])
	if err != nil {
		t.Fatalf("alert isn't base64: %v", err)
	}
	var a pulsesyncv1.Alert
	if err := proto.Unmarshal(b, &a); err != nil {
		t.Fatalf("alert isn't a pulsesync.v1.Alert: %v", err)
	}
	return data, &a
}

var alice = recipients.Recipient{Token: "tok", Platform: "ANDROID", UserID: "uid-alice"}

// TestPushFormat checks the push is what the app expects (pulsesync-mobile's
// README, "Alert pushes"; #52), and carries no patient data.
func TestPushFormat(t *testing.T) {
	in := testAlert("alert-1", pulsesyncv1.Severity_SEVERITY_CRITICAL)
	// A hop the push mustn't carry: hops are copied field by field, so a
	// field added to HopTimestamps isn't sent without a decision to.
	in.Hops.ReceivedAt = timestamppb.New(t0.Add(time.Second))
	body := msgFor(t, in).body(alice)
	m := body["message"].(map[string]any)
	if _, ok := m["notification"]; ok {
		t.Error("the push has a notification block; the app shows alerts itself")
	}
	if m["token"] != "tok" {
		t.Errorf("token %v", m["token"])
	}
	data, a := decodePush(t, body)
	if len(data) != 3 || data["type"] != "alert" || data["user_id"] != "uid-alice" {
		t.Errorf("data = %v, want exactly type, user_id and alert", data)
	}
	if a.GetAlertId() != "alert-1" || a.GetSeverity() != pulsesyncv1.Severity_SEVERITY_CRITICAL || a.GetMetric() != pulsesyncv1.Metric_METRIC_SPO2 {
		t.Errorf("alert = %v, want its ID, severity and metric", a)
	}
	sent := proto.CloneOf(in.GetHops())
	sent.ReceivedAt = nil
	if !proto.Equal(a.GetHops(), sent) {
		t.Errorf("hops = %v, want the five server-side hops %v", a.GetHops(), sent)
	}
	if a.GetPatientId() != "" || a.GetValue() != 0 || a.GetThreshold() != 0 || a.GetWindow() != nil {
		t.Errorf("the push carries patient data: %v", a)
	}
	// And nowhere in the request, encoded or not.
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := base64.StdEncoding.DecodeString(data["alert"])
	for _, where := range []string{string(raw), string(b)} {
		if strings.Contains(where, "pat-secret") {
			t.Errorf("the patient ID is in the push: %q", where)
		}
	}
}

func TestPushPriority(t *testing.T) {
	for _, severity := range []pulsesyncv1.Severity{pulsesyncv1.Severity_SEVERITY_CRITICAL, pulsesyncv1.Severity_SEVERITY_WARNING} {
		m := msgFor(t, testAlert("a", severity)).body(alice)["message"].(map[string]any)
		android := m["android"].(map[string]any)
		if android["priority"] != "HIGH" {
			t.Errorf("%v: Android priority %v, want HIGH for every alert", severity, android["priority"])
		}
		// An android notification block would make FCM show the push
		// itself, and the app's background handler wouldn't run.
		if _, ok := android["notification"]; ok {
			t.Errorf("%v: the push has an Android notification block", severity)
		}
		if web := m["webpush"].(map[string]any)["headers"].(map[string]string); web["Urgency"] != "high" {
			t.Errorf("%v: web push urgency %v, want high", severity, web["Urgency"])
		}
		apns := m["apns"].(map[string]any)
		if h := apns["headers"].(map[string]string); h["apns-push-type"] != "background" || h["apns-priority"] != "5" {
			t.Errorf("%v: APNs headers %v, want a background push at priority 5", severity, h)
		}
	}
}

func TestClassify(t *testing.T) {
	fcmErr := func(status, code string) string {
		return `{"error": {"code": 0, "status": "` + status + `", "details": [{"@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError", "errorCode": "` + code + `"}]}}`
	}
	//nolint:gosec // an FCM error response, not a credential
	tokenField := `{"error": {"status": "INVALID_ARGUMENT", "details": [
		{"@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError", "errorCode": "INVALID_ARGUMENT"},
		{"@type": "type.googleapis.com/google.rpc.BadRequest", "fieldViolations": [{"field": "message.token", "description": "Invalid registration token"}]}]}}`
	payloadField := `{"error": {"status": "INVALID_ARGUMENT", "details": [
		{"@type": "type.googleapis.com/google.rpc.BadRequest", "fieldViolations": [{"field": "message.data[0].key"}]}]}}`
	for name, c := range map[string]struct {
		status            int
		retryAfter, body  string
		retryable, remove bool
		wait              time.Duration
	}{
		"unregistered":                {404, "", fcmErr("NOT_FOUND", "UNREGISTERED"), false, true, 0},
		"bad token":                   {400, "", tokenField, false, true, 0},
		"bad payload keeps the token": {400, "", payloadField, false, false, 0},
		"sender mismatch":             {403, "", fcmErr("PERMISSION_DENIED", "SENDER_ID_MISMATCH"), false, true, 0},
		"quota, with Retry-After":     {429, "7", fcmErr("RESOURCE_EXHAUSTED", "QUOTA_EXCEEDED"), true, false, 7 * time.Second},
		"unavailable":                 {503, "", fcmErr("UNAVAILABLE", "UNAVAILABLE"), true, false, 0},
		"internal":                    {500, "", fcmErr("INTERNAL", "INTERNAL"), true, false, 0},
		"not JSON":                    {502, "", `<html>bad gateway</html>`, true, false, 0},
	} {
		e := classify(c.status, c.retryAfter, []byte(c.body))
		if e.retryable != c.retryable || e.removeToken != c.remove || e.retryAfter != c.wait || e.serviceLevel {
			t.Errorf("%s: retryable %v, remove %v, wait %v, service %v; want %v, %v, %v, false", name, e.retryable, e.removeToken, e.retryAfter, e.serviceLevel, c.retryable, c.remove, c.wait)
		}
		if e.code == "" {
			t.Errorf("%s: no code", name)
		}
	}
	// APNs or web push credentials missing (a 401): fails, keeps the token,
	// and isn't retried, or one token would hold up every alert (#10 review).
	if e := classify(401, "", []byte(fcmErr("UNAUTHENTICATED", "THIRD_PARTY_AUTH_ERROR"))); e.retryable || e.removeToken || e.serviceLevel {
		t.Errorf("THIRD_PARTY_AUTH_ERROR = %+v, want a plain failure", e)
	}
	// Failures that would fail every push: retried, and flagged.
	for name, c := range map[string]struct {
		status int
		body   string
	}{
		"revoked access":   {401, `{"error": {"status": "UNAUTHENTICATED"}}`},
		"missing role":     {403, `{"error": {"status": "PERMISSION_DENIED"}}`},
		"wrong endpoint":   {404, `{"error": {"status": "NOT_FOUND"}}`},
		"404 with no body": {404, ``},
	} {
		if e := classify(c.status, "", []byte(c.body)); !e.retryable || !e.serviceLevel || e.removeToken {
			t.Errorf("%s: %+v, want retryable and service-level", name, e)
		}
	}
	// Codes come from the response body, so only known ones are kept.
	if e := classify(500, "", []byte(fcmErr("SOMETHING_NEW", strings.Repeat("X", 200)))); e.code != "other" {
		t.Errorf("an unknown code = %q, want other", e.code)
	}
}

func TestFCMClientSend(t *testing.T) {
	var got struct {
		path, contentType string
		body              map[string]any
	}
	reply := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.path, got.contentType = r.URL.Path, r.Header.Get("Content-Type")
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &got.body)
		w.WriteHeader(reply)
		if reply != http.StatusOK {
			_, _ = io.WriteString(w, `{"error": {"status": "NOT_FOUND", "details": [{"errorCode": "UNREGISTERED"}]}}`)
		}
	}))
	defer srv.Close()
	c := &fcmClient{http: srv.Client(), endpoint: srv.URL, project: "proj-1"}
	msg := msgFor(t, testAlert("alert-1", pulsesyncv1.Severity_SEVERITY_CRITICAL))
	if err := c.send(t.Context(), recipients.Recipient{Token: "tok-1", UserID: "u"}, msg); err != nil {
		t.Fatal(err)
	}
	if got.path != "/v1/projects/proj-1/messages:send" || got.contentType != "application/json" {
		t.Errorf("request to %s (%s)", got.path, got.contentType)
	}
	if m, _ := got.body["message"].(map[string]any); m["token"] != "tok-1" || m["data"].(map[string]any)["type"] != "alert" {
		t.Errorf("body = %v", got.body)
	}
	reply = http.StatusNotFound
	var se *sendError
	if err := c.send(t.Context(), recipients.Recipient{Token: "tok-1"}, msg); !errors.As(err, &se) || !se.removeToken {
		t.Errorf("an UNREGISTERED reply = %v, want a sendError removing the token", err)
	}
	if strings.Contains(se.Error(), "tok-1") {
		t.Errorf("the error names the token: %s", se)
	}
	srv.Close()
	if se := asSendError(c.send(t.Context(), recipients.Recipient{Token: "tok-1"}, msg)); !se.retryable || se.code != "transport" {
		t.Errorf("an unreachable FCM = %+v, want retryable, code transport", se)
	}
}

func TestDryRunSendsNothing(t *testing.T) {
	var n int
	d := dryRun{sent: func(recipients.Recipient, message) { n++ }}
	if err := d.send(context.Background(), alice, message{}); err != nil || n != 1 || !isDryRun(d) {
		t.Errorf("dry run: err %v, logged %d", err, n)
	}
}

// refusedSource is a token source whose token endpoint answers status, as a
// revoked key gets 400 invalid_grant.
type refusedSource struct{ status int }

func (r refusedSource) Token() (*oauth2.Token, error) {
	return nil, &oauth2.RetrieveError{Response: &http.Response{StatusCode: r.status}, ErrorCode: "invalid_grant"}
}

func TestRefusedKeyIsServiceLevel(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("a request reached FCM without an access token")
	}))
	defer srv.Close()
	c := &fcmClient{http: srv.Client(), tokens: refusedSource{status: http.StatusBadRequest}, endpoint: srv.URL, project: "p"}
	msg := msgFor(t, testAlert("a", pulsesyncv1.Severity_SEVERITY_CRITICAL))
	se := asSendError(c.send(t.Context(), alice, msg))
	if se.code != "token_refused" || !se.serviceLevel || !se.retryable || se.status != http.StatusBadRequest {
		t.Errorf("a refused key = %+v, want token_refused, service-level, retryable", se)
	}
	// Google's own error is retried, but isn't the key's fault.
	c.tokens = refusedSource{status: http.StatusServiceUnavailable}
	if se := asSendError(c.send(t.Context(), alice, msg)); se.code != "transport" || se.serviceLevel || !se.retryable {
		t.Errorf("a token endpoint 503 = %+v, want a retryable transport error", se)
	}
}

// stalledSource never returns, like a token endpoint that hangs.
type stalledSource struct{ release chan struct{} }

func (s stalledSource) Token() (*oauth2.Token, error) {
	<-s.release
	return nil, errors.New("released")
}

func TestStalledTokenFetchEndsAtTheDeadline(t *testing.T) {
	src := stalledSource{release: make(chan struct{})}
	defer close(src.release)
	c := &fcmClient{http: http.DefaultClient, tokens: src, endpoint: "http://127.0.0.1:1", project: "p"}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	se := asSendError(c.send(ctx, alice, msgFor(t, testAlert("a", pulsesyncv1.Severity_SEVERITY_CRITICAL))))
	if took := time.Since(start); took > time.Second || !se.retryable || se.code != "transport" {
		t.Errorf("a stalled token fetch: %+v after %v, want a retryable transport error at the 100 ms deadline", se, took)
	}
}
