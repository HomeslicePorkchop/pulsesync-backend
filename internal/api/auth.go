package api

import (
	"context"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// googleCertsURL serves the public keys that sign Firebase ID tokens, as
// x509 certificates keyed by key ID.
const googleCertsURL = "https://www.googleapis.com/robot/v1/metadata/x509/securetoken@system.gserviceaccount.com"

const (
	// maxTokenLen bounds an ID token before it's parsed. Firebase's are about
	// 1 KiB, more with custom claims.
	maxTokenLen = 8 << 10
	// tokenLeeway allows for clock skew between Google and the API.
	tokenLeeway = time.Minute
	// keysRefetchAfter stops a stream of tokens with made-up key IDs from
	// refetching Google's keys more than once a minute.
	keysRefetchAfter = time.Minute
	// keysStaleFor is how long past their expiry the keys are still used while
	// Google can't be reached; after that no token can be checked.
	keysStaleFor = 24 * time.Hour
)

var (
	// errUnauthenticated means the request has no usable ID token: 401.
	errUnauthenticated = errors.New("missing or invalid ID token")
	// errForbidden means the token is valid but its user isn't on staff, or
	// lacks the role: 403.
	errForbidden = errors.New("not allowed")
	// errKeysUnavailable means Google's keys couldn't be fetched, so no token
	// can be checked: 503.
	errKeysUnavailable = errors.New("token signing keys unavailable")
)

// keySource returns the public key that signed a token, by its key ID.
type keySource interface {
	key(ctx context.Context, kid string) (*rsa.PublicKey, error)
}

// googleKeys fetches Firebase's signing keys and caches them for as long as
// Google's Cache-Control allows. A failed fetch keeps the keys it has, for up
// to keysStaleFor past their expiry.
type googleKeys struct {
	url    string
	client *http.Client
	now    func() time.Time

	mu        sync.Mutex // also makes fetches single-flight
	keys      map[string]*rsa.PublicKey
	expires   time.Time
	fetchedAt time.Time
	fetchErr  error // the last fetch's error, until one succeeds
}

func newGoogleKeys() *googleKeys {
	return &googleKeys{url: googleCertsURL, client: &http.Client{Timeout: 5 * time.Second}, now: time.Now}
}

func (g *googleKeys) key(ctx context.Context, kid string) (*rsa.PublicKey, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	k, ok := g.keys[kid]
	now := g.now()
	// Refetch when the keys expire, or for an unknown key ID (Google rotates
	// keys well before using new ones, but a fresh fetch costs little), at
	// most once a minute.
	if (now.After(g.expires) || !ok) && now.Sub(g.fetchedAt) >= keysRefetchAfter {
		g.fetchedAt = now
		keys, expires, err := g.fetch(ctx)
		g.fetchErr = err
		if err == nil {
			g.keys, g.expires = keys, expires
			k, ok = keys[kid]
		}
	}
	// While the last fetch failed, a missing or too-stale key means the token
	// can't be checked, not that it's invalid.
	if g.fetchErr != nil && (!ok || now.After(g.expires.Add(keysStaleFor))) {
		return nil, fmt.Errorf("%w: %w", errKeysUnavailable, g.fetchErr)
	}
	if !ok {
		return nil, fmt.Errorf("%w: unknown key ID", errUnauthenticated)
	}
	return k, nil
}

func (g *googleKeys) fetch(ctx context.Context) (map[string]*rsa.PublicKey, time.Time, error) {
	req, err := http.NewRequestWithContext(context.WithoutCancel(ctx), http.MethodGet, g.url, nil)
	if err != nil {
		return nil, time.Time{}, err
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, time.Time{}, fmt.Errorf("fetch signing keys: %s", resp.Status)
	}
	var certs map[string]string
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&certs); err != nil {
		return nil, time.Time{}, fmt.Errorf("fetch signing keys: %w", err)
	}
	keys, err := parseCerts(certs)
	if err != nil {
		return nil, time.Time{}, err
	}
	return keys, g.now().Add(maxAge(resp.Header.Get("Cache-Control"))), nil
}

// parseCerts parses PEM certificates keyed by key ID into their RSA keys.
func parseCerts(certs map[string]string) (map[string]*rsa.PublicKey, error) {
	keys := make(map[string]*rsa.PublicKey, len(certs))
	for kid, s := range certs {
		block, _ := pem.Decode([]byte(s))
		if block == nil {
			return nil, fmt.Errorf("signing key %q: not PEM", kid)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("signing key %q: %w", kid, err)
		}
		pub, ok := cert.PublicKey.(*rsa.PublicKey)
		if !ok {
			return nil, fmt.Errorf("signing key %q: not RSA", kid)
		}
		keys[kid] = pub
	}
	if len(keys) == 0 {
		return nil, errors.New("no signing keys")
	}
	return keys, nil
}

// maxAge reads max-age from a Cache-Control header, between a minute and a
// day, or an hour if there's none.
func maxAge(cacheControl string) time.Duration {
	for d := range strings.SplitSeq(cacheControl, ",") {
		if v, ok := strings.CutPrefix(strings.TrimSpace(d), "max-age="); ok {
			if n, err := strconv.Atoi(v); err == nil {
				return min(max(time.Duration(n)*time.Second, time.Minute), 24*time.Hour)
			}
		}
	}
	return time.Hour
}

// identity is who a valid ID token belongs to. email is empty unless
// Firebase verified it, since users can set any address on their account.
type identity struct {
	uid, email string
	expires    time.Time
}

// firebaseClaims are the ID token claims the API uses, besides the
// registered ones.
type firebaseClaims struct {
	jwt.RegisteredClaims
	Email         string `json:"email"`
	EmailVerified bool   `json:"email_verified"`
	AuthTime      int64  `json:"auth_time"`
}

// verifier checks Firebase ID tokens for one project, as Firebase documents:
// RS256 signed by one of Google's keys, audience the project ID, issuer
// https://securetoken.google.com/<project ID>, not expired, issued and
// authenticated in the past, with a non-empty subject (the user's UID).
type verifier struct {
	keys    keySource
	project string
	now     func() time.Time
}

func (v *verifier) verify(ctx context.Context, token string) (identity, error) {
	if token == "" || len(token) > maxTokenLen {
		return identity{}, errUnauthenticated
	}
	var c firebaseClaims
	_, err := jwt.ParseWithClaims(token, &c, func(t *jwt.Token) (any, error) {
		kid, _ := t.Header["kid"].(string)
		if kid == "" {
			return nil, errors.New("no key ID")
		}
		return v.keys.key(ctx, kid)
	},
		jwt.WithValidMethods([]string{jwt.SigningMethodRS256.Alg()}),
		jwt.WithAudience(v.project),
		jwt.WithIssuer("https://securetoken.google.com/"+v.project),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
		jwt.WithLeeway(tokenLeeway),
		jwt.WithTimeFunc(v.now),
	)
	if err != nil {
		if errors.Is(err, errKeysUnavailable) {
			return identity{}, errKeysUnavailable
		}
		return identity{}, errUnauthenticated
	}
	if c.Subject == "" || len(c.Subject) > 128 || c.IssuedAt == nil ||
		c.AuthTime <= 0 || time.Unix(c.AuthTime, 0).After(v.now().Add(tokenLeeway)) {
		return identity{}, errUnauthenticated
	}
	id := identity{uid: c.Subject, expires: c.ExpiresAt.Time}
	if c.EmailVerified {
		id.email = c.Email
	}
	return id, nil
}

// role is what a staff member may do.
type role string

const (
	viewer    role = "viewer"
	clinician role = "clinician"
)

// staffCache holds the staff table, so checking a request needs no query.
// It's reloaded every interval, so a removed user loses access within that.
type staffCache struct {
	load    func(context.Context) (map[string]role, error)
	members atomic.Pointer[map[string]role]
	m       *metrics
	log     *slog.Logger
}

func newStaffCache(ctx context.Context, load func(context.Context) (map[string]role, error), m *metrics, log *slog.Logger) (*staffCache, error) {
	s := &staffCache{load: load, m: m, log: log}
	if err := s.refresh(ctx); err != nil {
		return nil, fmt.Errorf("api: load staff: %w", err)
	}
	return s, nil
}

func (s *staffCache) run(ctx context.Context, interval time.Duration) {
	runEvery(ctx, interval, func() {
		if err := s.refresh(ctx); err != nil && ctx.Err() == nil {
			s.m.cacheErrors.WithLabelValues("staff").Inc()
			s.log.Warn("staff refresh failed; keeping the previous copy", slog.Any("error", err))
		}
	})
}

func (s *staffCache) refresh(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	members, err := s.load(ctx)
	if err != nil {
		return err
	}
	s.members.Store(&members)
	return nil
}

func (s *staffCache) roleOf(uid string) (role, bool) {
	r, ok := (*s.members.Load())[uid]
	return r, ok
}

func loadStaff(pool *pgxpool.Pool) func(context.Context) (map[string]role, error) {
	return func(ctx context.Context) (map[string]role, error) {
		rows, err := pool.Query(ctx, `SELECT uid, role FROM staff`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		members := map[string]role{}
		for rows.Next() {
			var uid, r string
			if err := rows.Scan(&uid, &r); err != nil {
				return nil, err
			}
			members[uid] = role(r)
		}
		return members, rows.Err()
	}
}

// principal is the staff member a request or connection acts as.
type principal struct {
	uid, email string
	role       role
	expires    time.Time
}

// authenticator turns an ID token into a principal.
type authenticator struct {
	verifier *verifier
	staff    interface{ roleOf(string) (role, bool) }
	m        *metrics
}

// authenticate returns the principal for token: errUnauthenticated if the
// token isn't valid, errForbidden if its user isn't on staff, or
// errKeysUnavailable.
func (a *authenticator) authenticate(ctx context.Context, token string) (principal, error) {
	id, err := a.verifier.verify(ctx, token)
	switch {
	case errors.Is(err, errKeysUnavailable):
		a.m.authFailures.WithLabelValues("keys_unavailable").Inc()
		return principal{}, err
	case err != nil:
		a.m.authFailures.WithLabelValues("invalid_token").Inc()
		return principal{}, err
	}
	r, ok := a.staff.roleOf(id.uid)
	if !ok {
		a.m.authFailures.WithLabelValues("not_staff").Inc()
		return principal{}, errForbidden
	}
	return principal{uid: id.uid, email: id.email, role: r, expires: id.expires}, nil
}

type principalKey struct{}

// requireAuth checks the request's bearer token and puts its principal in
// the request context.
func (a *authenticator) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The auth scheme is case-insensitive (RFC 9110 section 11.1).
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(scheme, "Bearer") {
			a.m.authFailures.WithLabelValues("missing_token").Inc()
			w.Header().Set("WWW-Authenticate", `Bearer realm="pulsesync"`)
			writeError(w, http.StatusUnauthorized, "unauthenticated", "send a Firebase ID token as Authorization: Bearer <token>")
			return
		}
		p, err := a.authenticate(r.Context(), strings.TrimSpace(token))
		switch {
		case errors.Is(err, errKeysUnavailable):
			writeError(w, http.StatusServiceUnavailable, "unavailable", "can't check ID tokens right now; try again")
			return
		case errors.Is(err, errForbidden):
			writeError(w, http.StatusForbidden, "forbidden", "this user isn't allowed to use the API")
			return
		case err != nil:
			w.Header().Set("WWW-Authenticate", `Bearer realm="pulsesync", error="invalid_token"`)
			writeError(w, http.StatusUnauthorized, "unauthenticated", "the ID token is invalid or expired")
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), principalKey{}, p)))
	})
}

// requireRole lets only principals with role want through; requireAuth must
// run first.
func requireRole(want role, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if principalFrom(r.Context()).role != want {
			writeError(w, http.StatusForbidden, "forbidden", "only a "+string(want)+" can do this")
			return
		}
		next(w, r)
	}
}

func principalFrom(ctx context.Context) principal {
	p, _ := ctx.Value(principalKey{}).(principal)
	return p
}

// runEvery calls fn every interval until ctx is cancelled.
func runEvery(ctx context.Context, interval time.Duration, fn func()) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			fn()
		}
	}
}
