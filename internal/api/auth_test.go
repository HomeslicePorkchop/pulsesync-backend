package api

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

const testProject = "pulsesync-test1"

var testKey = mustKey()

func mustKey() *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return k
}

// fixedKeys is a keySource with the test key under key ID "k1".
type fixedKeys map[string]*rsa.PublicKey

func (f fixedKeys) key(_ context.Context, kid string) (*rsa.PublicKey, error) {
	if k, ok := f[kid]; ok {
		return k, nil
	}
	return nil, errUnauthenticated
}

func testVerifier(now func() time.Time) *verifier {
	return &verifier{keys: fixedKeys{"k1": &testKey.PublicKey}, project: testProject, now: now}
}

// mint returns an ID token like Firebase's, signed with the test key, issued
// at now, changed by edit.
func mint(t *testing.T, now time.Time, edit func(jwt.MapClaims, *jwt.Token)) string {
	t.Helper()
	c := jwt.MapClaims{
		"iss": "https://securetoken.google.com/" + testProject, "aud": testProject,
		"sub": "uid-1", "email": "nurse@example.test", "email_verified": true,
		"iat": now.Unix(), "exp": now.Add(time.Hour).Unix(), "auth_time": now.Unix(),
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, c)
	tok.Header["kid"] = "k1"
	if edit != nil {
		edit(c, tok)
	}
	s, err := tok.SignedString(testKey)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestVerifierAcceptsAFirebaseToken(t *testing.T) {
	now := time.Now()
	id, err := testVerifier(func() time.Time { return now }).verify(t.Context(), mint(t, now, nil))
	if err != nil {
		t.Fatal(err)
	}
	if id.uid != "uid-1" || id.email != "nurse@example.test" || !id.expires.Equal(now.Add(time.Hour).Truncate(time.Second)) {
		t.Errorf("identity = %+v", id)
	}
	// An address Firebase hasn't verified isn't used.
	id, err = testVerifier(func() time.Time { return now }).verify(t.Context(), mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["email_verified"] = false }))
	if err != nil || id.email != "" {
		t.Errorf("with an unverified email, identity = %+v, %v; want no email", id, err)
	}
}

func TestVerifierRejectsBadTokens(t *testing.T) {
	now := time.Now()
	v := testVerifier(func() time.Time { return now })
	pubDER, err := x509.MarshalPKIXPublicKey(&testKey.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	for name, token := range map[string]string{
		"empty":           "",
		"garbage":         "not.a.token",
		"wrong audience":  mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["aud"] = "other-project" }),
		"wrong issuer":    mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["iss"] = "https://securetoken.google.com/other-project" }),
		"expired":         mint(t, now.Add(-2*time.Hour), nil),
		"no expiry":       mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { delete(c, "exp") }),
		"issued later":    mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["iat"] = now.Add(time.Hour).Unix() }),
		"no issued at":    mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { delete(c, "iat") }),
		"signed in later": mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["auth_time"] = now.Add(time.Hour).Unix() }),
		"no auth_time":    mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { delete(c, "auth_time") }),
		"empty subject":   mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["sub"] = "" }),
		"long subject":    mint(t, now, func(c jwt.MapClaims, _ *jwt.Token) { c["sub"] = strings.Repeat("u", 129) }),
		"unknown key":     mint(t, now, func(_ jwt.MapClaims, tok *jwt.Token) { tok.Header["kid"] = "k2" }),
		"no key ID":       mint(t, now, func(_ jwt.MapClaims, tok *jwt.Token) { delete(tok.Header, "kid") }),
		"too long":        strings.Repeat("a", maxTokenLen+1),
		"other signer": func() string {
			tok := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
				"iss": "https://securetoken.google.com/" + testProject, "aud": testProject, "sub": "uid-1",
				"iat": now.Unix(), "exp": now.Add(time.Hour).Unix(), "auth_time": now.Unix(),
			})
			tok.Header["kid"] = "k1"
			s, _ := tok.SignedString(mustKey())
			return s
		}(),
		"alg none": func() string {
			tok := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
				"iss": "https://securetoken.google.com/" + testProject, "aud": testProject, "sub": "uid-1",
				"iat": now.Unix(), "exp": now.Add(time.Hour).Unix(), "auth_time": now.Unix(),
			})
			tok.Header["kid"] = "k1"
			s, _ := tok.SignedString(jwt.UnsafeAllowNoneSignatureType)
			return s
		}(),
		// The public key used as an HMAC secret: the classic algorithm
		// confusion attack.
		"HS256 with the public key": func() string {
			tok := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
				"iss": "https://securetoken.google.com/" + testProject, "aud": testProject, "sub": "uid-1",
				"iat": now.Unix(), "exp": now.Add(time.Hour).Unix(), "auth_time": now.Unix(),
			})
			tok.Header["kid"] = "k1"
			s, _ := tok.SignedString(pubDER)
			return s
		}(),
	} {
		if _, err := v.verify(t.Context(), token); !errors.Is(err, errUnauthenticated) {
			t.Errorf("%s: verify() = %v, want errUnauthenticated", name, err)
		}
	}
	// Within the leeway, a slightly early iat or late exp is fine.
	if _, err := v.verify(t.Context(), mint(t, now.Add(30*time.Second), nil)); err != nil {
		t.Errorf("a token issued 30 s ahead of the API's clock was rejected: %v", err)
	}
}

// certsServer serves the test key as Google's certificate endpoint does.
func certsServer(t *testing.T, fetches *atomic.Int32, fail *atomic.Bool) *httptest.Server {
	t.Helper()
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "securetoken"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &testKey.PublicKey, testKey)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]string{"k1": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}))})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fetches.Add(1)
		if fail.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Cache-Control", "public, max-age=3600, must-revalidate")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestGoogleKeysCachesAndRefetches(t *testing.T) {
	var fetches atomic.Int32
	var fail atomic.Bool
	srv := certsServer(t, &fetches, &fail)
	now := time.Now()
	g := &googleKeys{url: srv.URL, client: srv.Client(), now: func() time.Time { return now }}

	fail.Store(true)
	if _, err := g.key(t.Context(), "k1"); !errors.Is(err, errKeysUnavailable) {
		t.Fatalf("with Google down and no keys, key() = %v, want errKeysUnavailable", err)
	}
	// Within the refetch limit the failure still stands: 503, not 401.
	now = now.Add(time.Second)
	if _, err := g.key(t.Context(), "k1"); !errors.Is(err, errKeysUnavailable) {
		t.Fatalf("within the refetch limit after a failed fetch, key() = %v, want errKeysUnavailable", err)
	}
	fail.Store(false)
	now = now.Add(keysRefetchAfter)
	k, err := g.key(t.Context(), "k1")
	if err != nil || !k.Equal(&testKey.PublicKey) {
		t.Fatalf("key() = %v, %v, want the served key", k, err)
	}
	// Cached for max-age: no fetch for a known key, nor more than once a
	// minute for unknown ones.
	n := fetches.Load()
	for range 5 {
		_, _ = g.key(t.Context(), "k1")
		_, _ = g.key(t.Context(), "made-up")
	}
	if fetches.Load() != n {
		t.Errorf("fetched %d more times within max-age and the refetch limit", fetches.Load()-n)
	}
	// Expired, with Google down: the old keys are kept.
	fail.Store(true)
	now = now.Add(2 * time.Hour)
	if _, err := g.key(t.Context(), "k1"); err != nil {
		t.Errorf("a failed refetch dropped the cached keys: %v", err)
	}
	if fetches.Load() != n+1 {
		t.Errorf("expired keys weren't refetched")
	}
	if _, err := g.key(t.Context(), "made-up"); !errors.Is(err, errKeysUnavailable) {
		t.Errorf("an unknown key ID while Google is down: key() = %v, want errKeysUnavailable", err)
	}
	// Too stale to trust.
	now = now.Add(keysStaleFor)
	if _, err := g.key(t.Context(), "k1"); !errors.Is(err, errKeysUnavailable) {
		t.Errorf("keys a day past their expiry: key() = %v, want errKeysUnavailable", err)
	}
	// Google back: fine again.
	fail.Store(false)
	now = now.Add(keysRefetchAfter)
	if _, err := g.key(t.Context(), "k1"); err != nil {
		t.Errorf("after Google recovered: %v", err)
	}
}

func TestMaxAge(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"public, max-age=19800, must-revalidate, no-transform": 19800 * time.Second,
		"max-age=1":      time.Minute,
		"max-age=999999": 24 * time.Hour,
		"":               time.Hour,
		"no-cache":       time.Hour,
	} {
		if got := maxAge(in); got != want {
			t.Errorf("maxAge(%q) = %v, want %v", in, got, want)
		}
	}
}

type fixedStaff map[string]role

func (s fixedStaff) roleOf(uid string) (role, bool) { r, ok := s[uid]; return r, ok }

func testAuth(staff fixedStaff) *authenticator {
	return &authenticator{verifier: testVerifier(time.Now), staff: staff, m: newMetrics()}
}

func TestRequireAuth(t *testing.T) {
	a := testAuth(fixedStaff{"uid-1": viewer})
	var got principal
	h := a.requireAuth(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = principalFrom(r.Context())
		w.WriteHeader(http.StatusNoContent)
	}))
	do := func(header string) *httptest.ResponseRecorder {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v1/me", nil)
		if header != "" {
			r.Header.Set("Authorization", header)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	good := mint(t, time.Now(), nil)
	other := mint(t, time.Now(), func(c jwt.MapClaims, _ *jwt.Token) { c["sub"] = "uid-2" })
	for name, tc := range map[string]struct {
		header string
		code   int
	}{
		"no header":         {"", http.StatusUnauthorized},
		"device key":        {"apikey abc", http.StatusUnauthorized},
		"basic":             {"Basic dXNlcjpwYXNz", http.StatusUnauthorized},
		"bad token":         {"Bearer nope", http.StatusUnauthorized},
		"not staff":         {"Bearer " + other, http.StatusForbidden},
		"staff token":       {"Bearer " + good, http.StatusNoContent},
		"lower-case scheme": {"bearer " + good, http.StatusNoContent},
	} {
		w := do(tc.header)
		if w.Code != tc.code {
			t.Errorf("%s: status %d, want %d (%s)", name, w.Code, tc.code, w.Body)
		}
		if tc.code == http.StatusUnauthorized && !strings.HasPrefix(w.Header().Get("WWW-Authenticate"), "Bearer") {
			t.Errorf("%s: 401 without WWW-Authenticate: Bearer", name)
		}
	}
	if got.uid != "uid-1" || got.role != viewer {
		t.Errorf("principal = %+v, want uid-1 as a viewer", got)
	}
	if testutil.ToFloat64(a.m.authFailures.WithLabelValues("not_staff")) != 1 {
		t.Error("the refused non-staff user wasn't counted")
	}
}

func TestRequireRole(t *testing.T) {
	h := requireRole(clinician, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	for r, want := range map[role]int{viewer: http.StatusForbidden, clinician: http.StatusNoContent} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/", nil)
		req = req.WithContext(context.WithValue(req.Context(), principalKey{}, principal{uid: "u", role: r}))
		w := httptest.NewRecorder()
		h(w, req)
		if w.Code != want {
			t.Errorf("%s: status %d, want %d", r, w.Code, want)
		}
	}
}

func TestStaffCacheKeepsTheLastGoodCopy(t *testing.T) {
	fail := false
	s, err := newStaffCache(t.Context(), func(context.Context) (map[string]role, error) {
		if fail {
			return nil, errors.New("db down")
		}
		return map[string]role{"uid-1": clinician}, nil
	}, newMetrics(), slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	fail = true
	if s.refresh(t.Context()) == nil {
		t.Fatal("refresh() hid the failure")
	}
	if r, ok := s.roleOf("uid-1"); !ok || r != clinician {
		t.Error("a failed refresh dropped the staff list")
	}
}
