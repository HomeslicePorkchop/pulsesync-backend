package alerts

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/compute/metadata"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/protobuf/proto"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/recipients"
)

// fcmScope is the OAuth scope for sending through FCM's HTTP v1 API.
const fcmScope = "https://www.googleapis.com/auth/firebase.messaging"

// sender sends one push to one recipient's registration token.
type sender interface {
	send(ctx context.Context, to recipients.Recipient, msg message) error
}

// message is what every recipient of an alert is sent, in the format the
// app expects (pulsesync-mobile's README, "Alert pushes"; #52): a data-only
// push whose `alert` is a pulsesync.v1.Alert in Protobuf binary, base64.
// The Alert carries only its ID, severity, metric and hop timestamps, not
// the patient ID or the reading: pushes pass through Google's servers (#2's
// review, #42). The app shows a generic alert; it will fetch the details
// over the authenticated API once that serves alerts (#39).
type message struct {
	alertID  string
	severity pulsesyncv1.Severity
	// alert is the stripped Alert, encoded.
	alert string
}

// newMessage builds the push for a, whose hops must include dispatched_at.
func newMessage(a *pulsesyncv1.Alert) (message, error) {
	// Field by field, hops included, so nothing added to Alert later goes
	// to Google without a decision to send it.
	h := a.GetHops()
	b, err := proto.Marshal(&pulsesyncv1.Alert{
		AlertId:  a.GetAlertId(),
		Severity: a.GetSeverity(),
		Metric:   a.GetMetric(),
		Hops: &pulsesyncv1.HopTimestamps{
			SentAt: h.GetSentAt(), IngestedAt: h.GetIngestedAt(), ConsumedAt: h.GetConsumedAt(),
			DetectedAt: h.GetDetectedAt(), DispatchedAt: h.GetDispatchedAt(),
		},
	})
	if err != nil {
		return message{}, fmt.Errorf("alert: %w", err)
	}
	return message{alertID: a.GetAlertId(), severity: a.GetSeverity(), alert: base64.StdEncoding.EncodeToString(b)}, nil
}

// body is msg as an FCM HTTP v1 request to a recipient: data only, with no
// notification block, so the app's code runs on arrival and shows the alert
// itself, on its own channel, with the content hidden on a secure lock
// screen. user_id is the token's owner: the app drops a push meant for
// anyone but the user signed in, as when a phone still has a previous
// user's token. Every alert goes at high priority, warnings too: the app
// shows them all on its high-importance channel, and a normal-priority data
// message can wait out Doze. APNs requires priority 5 for a background
// push, which iOS throttles and never delivers to a force-quit app, so on
// iOS alerts are best-effort until the app shows them through a
// notification service extension.
func (msg message) body(to recipients.Recipient) map[string]any {
	return map[string]any{"message": map[string]any{
		"token":   to.Token,
		"data":    map[string]string{"type": "alert", "user_id": to.UserID, "alert": msg.alert},
		"android": map[string]any{"priority": "HIGH"},
		"apns": map[string]any{
			"headers": map[string]string{"apns-priority": "5", "apns-push-type": "background"},
			"payload": map[string]any{"aps": map[string]any{"content-available": 1}},
		},
		"webpush": map[string]any{"headers": map[string]string{"Urgency": "high"}},
	}}
}

// fcmClient sends through FCM's HTTP v1 API, with an access token from
// tokens on each request (none if tokens is nil, for tests).
type fcmClient struct {
	http     *http.Client
	tokens   oauth2.TokenSource
	endpoint string // e.g. https://fcm.googleapis.com
	project  string
}

// tokenWithin returns a token from src, or ctx's error if that takes
// longer than ctx allows. oauth2's sources ignore any deadline, and fetch
// while holding a lock that every push waits on, so a stalled token
// endpoint would otherwise hold each attempt for as long as the fetch takes.
// A fetch abandoned here finishes in the background, bounded by the token
// client's own timeout.
func tokenWithin(ctx context.Context, src oauth2.TokenSource) (*oauth2.Token, error) {
	type result struct {
		token *oauth2.Token
		err   error
	}
	done := make(chan result, 1)
	go func() {
		t, err := src.Token()
		done <- result{t, err}
	}()
	select {
	case r := <-done:
		return r.token, r.err
	case <-ctx.Done():
		return nil, fmt.Errorf("access token: %w", ctx.Err())
	}
}

// sendError is a failed send: whether to try again (after retryAfter, if
// FCM said), or whether the token is no longer valid and should be removed.
// Neither means the push can't be sent as it is, e.g. a malformed payload.
// serviceLevel means the failure isn't about this push but would fail every
// one: the service account, its role, or the endpoint.
type sendError struct {
	status       int    // the HTTP status, or 0 if there was no response
	code         string // a fcmCodes value, "transport" or "other"
	retryable    bool
	removeToken  bool
	serviceLevel bool
	retryAfter   time.Duration
	err          error
}

// fcmCodes are the error codes reported as themselves, in logs and the
// alerts_fcm_errors_total label; any other code from the response body
// becomes "other", so a misbehaving endpoint can't add label values. Two
// more come from no response: "transport" (no answer) and "token_refused"
// (Google refused the service account key).
var fcmCodes = map[string]bool{
	"UNSPECIFIED_ERROR": true, "INVALID_ARGUMENT": true, "UNREGISTERED": true, "SENDER_ID_MISMATCH": true,
	"QUOTA_EXCEEDED": true, "UNAVAILABLE": true, "INTERNAL": true, "THIRD_PARTY_AUTH_ERROR": true,
	"UNAUTHENTICATED": true, "PERMISSION_DENIED": true, "NOT_FOUND": true, "RESOURCE_EXHAUSTED": true,
}

func (e *sendError) Error() string {
	if e.err != nil {
		return "fcm: " + e.err.Error()
	}
	return fmt.Sprintf("fcm: %d %s", e.status, e.code)
}

func (e *sendError) Unwrap() error { return e.err }

// maxErrorBody bounds the error response read.
const maxErrorBody = 64 << 10

func (c *fcmClient) send(ctx context.Context, to recipients.Recipient, msg message) error {
	b, err := json.Marshal(msg.body(to))
	if err != nil {
		return &sendError{err: err}
	}
	url := c.endpoint + "/v1/projects/" + c.project + "/messages:send"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return &sendError{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	if c.tokens != nil {
		token, err := tokenWithin(ctx, c.tokens)
		if err != nil {
			return tokenError(err)
		}
		token.SetAuthHeader(req)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		// No answer: the request may not have arrived.
		return &sendError{code: "transport", retryable: true, err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	if resp.StatusCode/100 == 2 {
		return nil
	}
	return classify(resp.StatusCode, resp.Header.Get("Retry-After"), body)
}

// tokenError classifies a failure to get an access token. Google refusing
// the credentials (keyRefused: a 4xx other than 429, from the token endpoint
// or the metadata server) means no push can be sent: service-level. Anything
// else, a 429, a 5xx or no answer, is retried as a transport error.
func tokenError(err error) *sendError {
	if status, refused := keyRefused(err); refused {
		return &sendError{status: status, code: "token_refused", retryable: true, serviceLevel: true, err: err}
	}
	return &sendError{code: "transport", retryable: true, err: err}
}

// keyRefused reports whether err is Google refusing the service account's
// credentials with a 4xx, and the status: its token endpoint refusing a key
// (revoked, or its account deleted), or the metadata server refusing a token
// (404 when the VM has no service account attached). A 429 is only Google
// asking to slow down, so it's retried like a 5xx, and doesn't stop the
// service at startup.
func keyRefused(err error) (int, bool) {
	refused := func(status int) bool { return status/100 == 4 && status != http.StatusTooManyRequests }
	var re *oauth2.RetrieveError
	if errors.As(err, &re) && re.Response != nil {
		return re.Response.StatusCode, refused(re.Response.StatusCode)
	}
	var me *metadata.Error
	if errors.As(err, &me) {
		return me.Code, refused(me.Code)
	}
	var nd metadata.NotDefinedError
	if errors.As(err, &nd) {
		return http.StatusNotFound, true
	}
	return 0, false
}

// adcCredentials returns Google's application default credentials for FCM
// (FCM_CREDENTIALS=adc, #146): on GCP, the attached service account, through
// the metadata server. ADC looks first in GOOGLE_APPLICATION_CREDENTIALS and
// gcloud's well-known file, which can hold a developer's own login, so only a
// service account is accepted. The returned ProjectID is the service
// account's project: for the metadata server's account, the library would
// give the VM's project, which can differ. tokenCtx carries the token
// source's HTTP client; ctx bounds reading the VM's account.
func adcCredentials(ctx, tokenCtx context.Context) (*google.Credentials, error) {
	creds, err := google.FindDefaultCredentials(tokenCtx, fcmScope)
	if err != nil {
		if os.Getenv("GOOGLE_APPLICATION_CREDENTIALS") != "" {
			// The error can quote the file; say only what's wrong with it.
			return nil, errors.New("alerts: FCM_CREDENTIALS=adc, but GOOGLE_APPLICATION_CREDENTIALS doesn't name a usable credentials file")
		}
		// Either none were found, or gcloud's well-known file couldn't be
		// read as credentials.
		return nil, fmt.Errorf("alerts: FCM_CREDENTIALS=adc, but the application default credentials couldn't be loaded (on GCP, attach a service account to the VM): %w", err)
	}
	if creds.JSON != nil {
		var f struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(creds.JSON, &f) != nil || f.Type == "" {
			return nil, errors.New("alerts: FCM_CREDENTIALS=adc found unrecognised credentials in GOOGLE_APPLICATION_CREDENTIALS or gcloud's well-known file, not a service account")
		}
		if f.Type != "service_account" {
			why := ""
			if f.Type == "authorized_user" {
				why = ": a personal gcloud login isn't used for pushes"
			}
			return nil, fmt.Errorf("alerts: FCM_CREDENTIALS=adc found credentials of type %q in GOOGLE_APPLICATION_CREDENTIALS or gcloud's well-known file, not a service account%s", f.Type, why)
		}
		return creds, nil
	}
	project, err := vmAccountProject(ctx)
	if err != nil {
		return nil, err
	}
	creds.ProjectID = project
	return creds, nil
}

// vmAccountProject returns the project of the service account attached to
// the VM, from its email (NAME@PROJECT.iam.gserviceaccount.com). Any other
// account is refused: the Compute Engine default account
// (NUMBER-compute@developer.gserviceaccount.com) usually has the project's
// Editor role, which every container on the VM could then use. Unlike a
// failed token fetch at startup, any failure to read the email (after the
// metadata client's own retries) stops the service: without it the project
// can't be checked, and the container's restart policy tries again.
func vmAccountProject(ctx context.Context) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, stepTimeout)
	defer cancel()
	email, err := metadata.NewClient(&http.Client{Timeout: stepTimeout}).GetWithContext(ctx, "instance/service-accounts/default/email")
	var nd metadata.NotDefinedError
	switch {
	case errors.As(err, &nd):
		return "", errors.New("alerts: FCM_CREDENTIALS=adc, but no service account is attached to the VM")
	case err != nil:
		return "", fmt.Errorf("alerts: FCM_CREDENTIALS=adc, but the VM's service account couldn't be read from the metadata server: %w", err)
	}
	email = strings.TrimSpace(email)
	name, domain, _ := strings.Cut(email, "@")
	project, ok := strings.CutSuffix(domain, ".iam.gserviceaccount.com")
	if name == "" || !ok || project == "" {
		return "", fmt.Errorf("alerts: FCM_CREDENTIALS=adc, but the VM's service account %q isn't a service account you created: attach one with only the Firebase Cloud Messaging API Admin role, not the Compute Engine default account", email)
	}
	return project, nil
}

// fcmErrorBody is the parts of an FCM error response classify reads.
type fcmErrorBody struct {
	Error struct {
		Status  string `json:"status"`
		Details []struct {
			Type            string `json:"@type"`
			ErrorCode       string `json:"errorCode"`
			FieldViolations []struct {
				Field string `json:"field"`
			} `json:"fieldViolations"`
		} `json:"details"`
	} `json:"error"`
}

// classify turns an FCM error response into a sendError, by FCM's error
// code first (FCM's ErrorCode reference), then the HTTP status.
//
//   - The token is removed when FCM says it's unregistered, belongs to
//     another sender, or is invalid with the token named as the field at
//     fault: INVALID_ARGUMENT also means a bad message, and treating that as
//     a bad token would delete every recipient's token on a payload bug.
//   - THIRD_PARTY_AUTH_ERROR (a 401) means the project's APNs or web push
//     credentials are missing or invalid: it won't change by retrying, and it
//     isn't the token's fault, so the push fails and the token stays.
//   - Overload and server errors are retried.
//   - Other 401s, 403s and 404s mean the service account, its role or the
//     endpoint is wrong, so every push would fail: retried, and serviceLevel.
func classify(status int, retryAfter string, body []byte) *sendError {
	var parsed fcmErrorBody
	_ = json.Unmarshal(body, &parsed)
	code := parsed.Error.Status
	tokenAtFault := false
	for _, d := range parsed.Error.Details {
		if d.ErrorCode != "" {
			code = d.ErrorCode
		}
		for _, v := range d.FieldViolations {
			tokenAtFault = tokenAtFault || v.Field == "message.token"
		}
	}
	e := &sendError{status: status, code: code}
	if !fcmCodes[e.code] {
		e.code = "other"
	}
	switch {
	case code == "UNREGISTERED" || code == "SENDER_ID_MISMATCH":
		e.removeToken = true
	case code == "INVALID_ARGUMENT" && tokenAtFault:
		e.removeToken = true
	case code == "THIRD_PARTY_AUTH_ERROR":
	case status == http.StatusTooManyRequests || status >= 500 ||
		code == "QUOTA_EXCEEDED" || code == "UNAVAILABLE" || code == "INTERNAL":
		e.retryable = true
		if s, err := strconv.Atoi(retryAfter); err == nil && s > 0 {
			e.retryAfter = time.Duration(s) * time.Second
		}
	case status == http.StatusUnauthorized || status == http.StatusForbidden || status == http.StatusNotFound:
		e.retryable, e.serviceLevel = true, true
	}
	return e
}

// dryRun logs instead of sending, when there's no service account key.
type dryRun struct {
	sent func(to recipients.Recipient, msg message)
}

func (d dryRun) send(_ context.Context, to recipients.Recipient, msg message) error {
	d.sent(to, msg)
	return nil
}

// asSendError returns err as a *sendError, treating anything else as
// retryable.
func asSendError(err error) *sendError {
	var se *sendError
	if errors.As(err, &se) {
		return se
	}
	return &sendError{code: "transport", retryable: true, err: err}
}
