package api

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/recipients"
)

// testStaff adds a staff member no other test uses, and deletes them, with
// their tokens and follows, afterwards.
func (s stack) testStaff(t *testing.T) string {
	t.Helper()
	uid := fmt.Sprintf("it-api-staff-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	if _, err := s.db.Exec(t.Context(), `INSERT INTO staff (uid, email, role) VALUES ($1, 'it@example.com', 'viewer')`, uid); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.db.Exec(context.Background(), `DELETE FROM staff WHERE uid = $1`, uid) })
	return uid
}

// testToken is an FCM token no other test uses.
func testToken(name string) string {
	return fmt.Sprintf("it-fcm-%s-%016x", name, rand.Uint64()) //nolint:gosec // not security-sensitive
}

func register(t *testing.T, srv *httptest.Server, uid, token, platform string) {
	t.Helper()
	if code := call(t, srv, uid, "POST", "/v1/me/fcm-tokens", fmt.Sprintf(`{"token": %q, "platform": %q}`, token, platform), nil); code != 204 {
		t.Fatalf("registering %s for %s = %d, want 204", token, uid, code)
	}
}

func follow(t *testing.T, srv *httptest.Server, uid string, patients, wards []string) {
	t.Helper()
	body := fmt.Sprintf(`{"patient_ids": %s, "wards": %s}`, jsonList(patients), jsonList(wards))
	if code := call(t, srv, uid, "PUT", "/v1/me/follows", body, nil); code != 200 {
		t.Fatalf("PUT /v1/me/follows for %s = %d, want 200", uid, code)
	}
}

func jsonList(ss []string) string {
	q := make([]string, len(ss))
	for i, v := range ss {
		q[i] = fmt.Sprintf("%q", v)
	}
	return "[" + strings.Join(q, ", ") + "]"
}

// recipientsOf returns the tokens the alert service would send patient's
// alerts to.
func recipientsOf(t *testing.T, reg *recipients.Registry, patient string) []string {
	t.Helper()
	rs, err := reg.ForPatient(t.Context(), patient)
	if err != nil {
		t.Fatal(err)
	}
	tokens := make([]string, len(rs))
	for i, r := range rs {
		tokens[i] = r.Token
	}
	return tokens
}

// TestIntegrationFCMRegistry checks the mobile app can register a token and
// choose what it follows, and the alert service then finds the right
// recipients for a patient (#9).
func TestIntegrationFCMRegistry(t *testing.T) {
	s := integrationStack(t)
	p1, w1, _ := s.testPatient(t)
	p2, w2, _ := s.testPatient(t)
	alice, bob := s.testStaff(t), s.testStaff(t)
	srv := s.apiServerFor(t, fixedStaff{alice: viewer, bob: clinician})
	reg := recipients.New(s.alertsDB)
	phone, browser, bobPhone := testToken("phone"), testToken("browser"), testToken("bob")

	// Alice follows p1 on two devices; Bob follows p2's ward.
	register(t, srv, alice, phone, "android")
	register(t, srv, alice, browser, "web")
	register(t, srv, bob, bobPhone, "ios")
	follow(t, srv, alice, []string{p1}, nil)
	follow(t, srv, bob, nil, []string{w2})
	if got, want := recipientsOf(t, reg, p1), sorted(phone, browser); !slices.Equal(got, want) {
		t.Errorf("recipients of p1 = %v, want Alice's %v", got, want)
	}
	if got := recipientsOf(t, reg, p2); !slices.Equal(got, []string{bobPhone}) {
		t.Errorf("recipients of p2 = %v, want Bob's phone through the ward", got)
	}
	rs, _ := reg.ForPatient(t.Context(), p2)
	if len(rs) != 1 || rs[0].Platform != "IOS" {
		t.Errorf("Bob's recipient = %+v, want platform IOS", rs)
	}
	if got := recipientsOf(t, reg, "no-such-patient"); len(got) != 0 {
		t.Errorf("recipients of an unknown patient = %v", got)
	}

	// Following p1 and its ward still sends each token once.
	follow(t, srv, alice, []string{p1, p1}, []string{w1})
	if got := recipientsOf(t, reg, p1); len(got) != 2 {
		t.Errorf("recipients of p1 followed twice over = %v, want each of Alice's tokens once", got)
	}
	var f Follows
	if code := call(t, srv, alice, "GET", "/v1/me/follows", "", &f); code != 200 || !slices.Equal(f.PatientIDs, []string{p1}) || !slices.Equal(f.Wards, []string{w1}) {
		t.Errorf("GET /v1/me/follows = %d %+v, want p1 and w1", code, f)
	}

	// An unknown patient or ward changes nothing.
	for _, body := range []string{
		fmt.Sprintf(`{"patient_ids": [%q, "no-such-patient"], "wards": []}`, p2),
		`{"patient_ids": [], "wards": ["no-such-ward"]}`,
	} {
		if code := call(t, srv, alice, "PUT", "/v1/me/follows", body, nil); code != 400 {
			t.Errorf("PUT /v1/me/follows %s = %d, want 400", body, code)
		}
	}
	if call(t, srv, alice, "GET", "/v1/me/follows", "", &f); !slices.Equal(f.PatientIDs, []string{p1}) || !slices.Equal(f.Wards, []string{w1}) {
		t.Errorf("follows after refused edits = %+v, want them unchanged", f)
	}

	// Someone else can't unregister Alice's token; she can.
	if code := call(t, srv, bob, "DELETE", "/v1/me/fcm-tokens", fmt.Sprintf(`{"token": %q}`, browser), nil); code != 204 {
		t.Errorf("Bob unregistering Alice's token = %d, want 204", code)
	}
	if got := recipientsOf(t, reg, p1); len(got) != 2 {
		t.Errorf("after Bob unregistered Alice's token, recipients of p1 = %v; it should still be there", got)
	}
	if code := call(t, srv, alice, "DELETE", "/v1/me/fcm-tokens", fmt.Sprintf(`{"token": %q}`, browser), nil); code != 204 {
		t.Errorf("Alice unregistering her token = %d, want 204", code)
	}
	if got := recipientsOf(t, reg, p1); !slices.Equal(got, []string{phone}) {
		t.Errorf("after Alice unregistered her browser, recipients of p1 = %v, want her phone", got)
	}

	// Bob signs in on Alice's phone: the token is his now.
	register(t, srv, bob, phone, "android")
	if got := recipientsOf(t, reg, p1); len(got) != 0 {
		t.Errorf("after the phone moved to Bob, recipients of p1 = %v, want none", got)
	}
	if got := recipientsOf(t, reg, p2); !slices.Equal(got, sorted(phone, bobPhone)) {
		t.Errorf("after the phone moved to Bob, recipients of p2 = %v, want both of his", got)
	}

	// A token FCM rejected is removed; one not registered for StaleAfter is skipped.
	if n, err := reg.Remove(t.Context(), bobPhone, "it-fcm-never-registered"); err != nil || n != 1 {
		t.Errorf("Remove = %d, %v; want 1 removed", n, err)
	}
	if _, err := s.db.Exec(t.Context(), `UPDATE fcm_tokens SET last_seen_at = $2 WHERE token = $1`, phone, time.Now().Add(-recipients.StaleAfter-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if got := recipientsOf(t, reg, p2); len(got) != 0 {
		t.Errorf("recipients of p2 with a removed and a stale token = %v, want none", got)
	}
	register(t, srv, bob, phone, "android")
	if got := recipientsOf(t, reg, p2); !slices.Equal(got, []string{phone}) {
		t.Errorf("after registering the stale token again, recipients of p2 = %v", got)
	}

	// Leaving staff takes a user's tokens and follows with them, even before
	// the API's staff list reloads.
	if _, err := s.db.Exec(t.Context(), `DELETE FROM staff WHERE uid = $1`, bob); err != nil {
		t.Fatal(err)
	}
	if got := recipientsOf(t, reg, p2); len(got) != 0 {
		t.Errorf("after Bob left staff, recipients of p2 = %v, want none", got)
	}
	if code := call(t, srv, bob, "POST", "/v1/me/fcm-tokens", fmt.Sprintf(`{"token": %q, "platform": "ios"}`, bobPhone), nil); code != 403 {
		t.Errorf("registering after leaving staff = %d, want 403", code)
	}
	if code := call(t, srv, bob, "PUT", "/v1/me/follows", `{"patient_ids": [], "wards": []}`, nil); code != 403 {
		t.Errorf("PUT /v1/me/follows after leaving staff = %d, want 403", code)
	}
	if code := call(t, srv, "uid-nobody", "POST", "/v1/me/fcm-tokens", `{"token": "x", "platform": "web"}`, nil); code != 403 {
		t.Errorf("registering as a non-staff user = %d, want 403", code)
	}
}

// TestIntegrationFCMTokensPerUser checks a user keeps only their
// maxTokensPerUser most recently registered tokens.
func TestIntegrationFCMTokensPerUser(t *testing.T) {
	s := integrationStack(t)
	uid := s.testStaff(t)
	srv := s.apiServerFor(t, fixedStaff{uid: viewer})
	tokens := make([]string, maxTokensPerUser+2)
	for i := range tokens {
		tokens[i] = testToken(fmt.Sprintf("n%02d", i))
	}
	for _, tok := range tokens[:maxTokensPerUser] {
		register(t, srv, uid, tok, "android")
	}
	// Registering the oldest again, while it's still kept, makes it the
	// newest, so the next two registrations drop the second and third.
	register(t, srv, uid, tokens[0], "android")
	for _, tok := range tokens[maxTokensPerUser:] {
		register(t, srv, uid, tok, "android")
	}
	rows, err := s.db.Query(t.Context(), `SELECT token FROM fcm_tokens WHERE user_id = $1`, uid)
	if err != nil {
		t.Fatal(err)
	}
	var kept []string
	for rows.Next() {
		var tok string
		if err := rows.Scan(&tok); err != nil {
			t.Fatal(err)
		}
		kept = append(kept, tok)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := append([]string{tokens[0]}, tokens[3:]...)
	if slices.Sort(kept); !slices.Equal(kept, sorted(want...)) {
		t.Errorf("kept %d tokens %v, want the %d most recently registered %v", len(kept), kept, maxTokensPerUser, sorted(want...))
	}
}

func sorted(ss ...string) []string {
	out := slices.Clone(ss)
	slices.Sort(out)
	return out
}

// TestIntegrationKongPassesTheLargestFollows checks Kong forwards a follows
// list as long as the API accepts (#9), and refuses one over the API's body
// limit itself.
func TestIntegrationKongPassesTheLargestFollows(t *testing.T) {
	s := integrationStack(t)
	if s.apiURL == "" {
		t.Skip("API_TEST_URL isn't set")
	}
	ids := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("%03d-%s", i, strings.Repeat("x", 124))
		}
		return out
	}
	largest := fmt.Sprintf(`{"patient_ids": %s, "wards": %s}`, jsonList(ids(maxFollowedPatients)), jsonList(ids(maxFollowedWards)))
	tooLarge := largest + strings.Repeat(" ", maxRegistryBody+1-len(largest))
	for _, c := range []struct {
		name, body string
		// chunked sends the body without a Content-Length, so Kong has to
		// read it to measure it.
		chunked bool
		want    int
	}{
		// Kong forwards it, and the API refuses the forged token.
		{"largest follows", largest, false, http.StatusUnauthorized},
		{"largest follows, chunked", largest, true, http.StatusUnauthorized},
		{"over the API's limit", tooLarge, false, http.StatusRequestEntityTooLarge},
		{"over the API's limit, chunked", tooLarge, true, http.StatusRequestEntityTooLarge},
	} {
		var body io.Reader = strings.NewReader(c.body)
		if c.chunked {
			body = io.MultiReader(body) // hides the length from net/http
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPut, s.apiURL+"/v1/me/follows", body)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+token(t, "uid-c"))
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		// 0 with a body, like -1, means the length is unknown: sent chunked.
		if c.chunked != (req.ContentLength <= 0) {
			t.Fatalf("%s: ContentLength = %d; the request isn't sent as intended", c.name, req.ContentLength)
		}
		if resp.StatusCode != c.want {
			t.Errorf("%s (%d bytes): PUT /v1/me/follows through Kong = %d, want %d", c.name, len(c.body), resp.StatusCode, c.want)
		}
	}
}
