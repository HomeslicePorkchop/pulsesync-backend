package alerts

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"cloud.google.com/go/compute/metadata"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"golang.org/x/oauth2"
)

// tokenServer is a fake Google token endpoint answering status: 200 with an
// access token, or a 4xx/5xx error. It counts the requests it gets.
func tokenServer(t *testing.T, status int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if status == http.StatusOK {
			_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":3600}`))
			return
		}
		_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"refused"}`))
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

// testKey is an RSA key in PKCS#8 PEM, generated once: generating one per
// test would be slow.
var testKey = func() string {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(k)
	if err != nil {
		panic(err)
	}
	return string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
}()

// writeJSON writes v as JSON to a new file in dir and returns its path.
func writeJSON(t *testing.T, dir, name string, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// serviceAccountKey writes a service account key for project whose tokens
// come from tokenURL, and returns its path.
func serviceAccountKey(t *testing.T, project, tokenURL string) string {
	t.Helper()
	return writeJSON(t, t.TempDir(), "key.json", map[string]string{
		"type": "service_account", "project_id": project, "private_key_id": "1", "private_key": testKey,
		"client_email": "pulsesync-alerts@" + project + ".iam.gserviceaccount.com", "client_id": "1", "token_uri": tokenURL,
	})
}

// gcloudLogin makes HOME a directory whose gcloud well-known file holds a
// developer's own login (authorized_user) whose tokens come from tokenURL.
func gcloudLogin(t *testing.T, tokenURL string) {
	t.Helper()
	home := t.TempDir()
	writeJSON(t, home, ".config/gcloud/application_default_credentials.json", map[string]string{
		"type": "authorized_user", "client_id": "c", "client_secret": "s", "refresh_token": "r",
		"quota_project_id": "p", "token_uri": tokenURL,
	})
	t.Setenv("HOME", home)
}

// noADC clears GOOGLE_APPLICATION_CREDENTIALS and gcloud's well-known file,
// and points the metadata server at a closed local port. That also makes the
// process count as on GCE (cached for the whole process): if a test let the
// metadata package probe the real 169.254.169.254 instead, it would cache
// "not on GCE" for the tests after it, and TestADCSenderOnGCE would depend on
// the order the tests run in. So the off-GCP "couldn't be loaded" error can't
// be tested here; it's checked against the compose stack instead.
func noADC(t *testing.T) {
	t.Helper()
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	t.Setenv("HOME", t.TempDir())
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(closed.URL, "http://"))
}

// emptyFile is the key file compose mounts without a key: /dev/null.
func emptyFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "empty.json")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestWithoutADCTheServiceRunsDryEvenWithGcloudCredentials(t *testing.T) {
	srv, hits := tokenServer(t, http.StatusOK)
	gcloudLogin(t, srv.URL)
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", serviceAccountKey(t, "p", srv.URL))
	for name, file := range map[string]string{"unset": "", "empty file": emptyFile(t)} {
		t.Run(name, func(t *testing.T) {
			m := newMetrics()
			s, err := newSender(t.Context(), Config{FirebaseProjectID: "p", CredentialsFile: file, FCMEndpoint: defaultFCMEndpoint}, m, slog.New(slog.DiscardHandler))
			if err != nil || !isDryRun(s) || testutil.ToFloat64(m.dryRun) != 1 {
				t.Fatalf("newSender() = %T, %v, alerts_dry_run %v; want a dry run", s, err, testutil.ToFloat64(m.dryRun))
			}
		})
	}
	if hits.Load() != 0 {
		t.Errorf("%d token requests without FCM_CREDENTIALS=adc, want none", hits.Load())
	}
}

func TestADCSender(t *testing.T) {
	ok, _ := tokenServer(t, http.StatusOK)
	refused, _ := tokenServer(t, http.StatusBadRequest)
	unavailable, _ := tokenServer(t, http.StatusServiceUnavailable)
	key := serviceAccountKey(t, "p", ok.URL)
	for _, tc := range []struct {
		name    string
		setup   func(t *testing.T) Config
		wantErr string // "" means it starts and pushes for real
	}{
		{"service account", func(t *testing.T) Config {
			noADC(t)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", key)
			return Config{CredentialsFile: emptyFile(t)}
		}, ""},
		{"Google unavailable at startup", func(t *testing.T) Config {
			noADC(t)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", serviceAccountKey(t, "p", unavailable.URL))
			return Config{}
		}, ""},
		{"another project", func(t *testing.T) Config {
			noADC(t)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", serviceAccountKey(t, "other", ok.URL))
			return Config{}
		}, `application default credentials are for project "other", not FIREBASE_PROJECT_ID "p"`},
		{"refused", func(t *testing.T) Config {
			noADC(t)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", serviceAccountKey(t, "p", refused.URL))
			return Config{}
		}, "Google refused the application default credentials"},
		{"a key file too", func(t *testing.T) Config {
			noADC(t)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", key)
			return Config{CredentialsFile: key}
		}, "set FCM_CREDENTIALS=adc or a key in FCM_CREDENTIALS_FILE, not both"},
		{"a personal gcloud login", func(t *testing.T) Config {
			noADC(t)
			gcloudLogin(t, ok.URL)
			return Config{}
		}, `credentials of type "authorized_user"`},
		{"an unusable GOOGLE_APPLICATION_CREDENTIALS", func(t *testing.T) Config {
			noADC(t)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", filepath.Join(t.TempDir(), "missing.json"))
			return Config{}
		}, "GOOGLE_APPLICATION_CREDENTIALS doesn't name a usable credentials file"},
		{"an OAuth client file, which has no type", func(t *testing.T) Config {
			noADC(t)
			t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", writeJSON(t, t.TempDir(), "client.json", map[string]any{"installed": map[string]any{
				"client_id": "c", "client_secret": "s", "redirect_uris": []string{"http://localhost"},
				"auth_uri": ok.URL + "/auth", "token_uri": ok.URL,
			}}))
			return Config{}
		}, "found unrecognised credentials"},
		{"a broken gcloud file", func(t *testing.T) Config {
			noADC(t)
			home := t.TempDir()
			writeJSON(t, home, ".config/gcloud/application_default_credentials.json", "not an object")
			t.Setenv("HOME", home)
			return Config{}
		}, "the application default credentials couldn't be loaded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.setup(t)
			cfg.UseADC, cfg.FirebaseProjectID, cfg.FCMEndpoint = true, "p", defaultFCMEndpoint
			m := newMetrics()
			s, err := newSender(t.Context(), cfg, m, slog.New(slog.DiscardHandler))
			if tc.wantErr == "" {
				if err != nil || isDryRun(s) || testutil.ToFloat64(m.dryRun) != 0 {
					t.Fatalf("newSender() = %T, %v, alerts_dry_run %v; want an FCM client", s, err, testutil.ToFloat64(m.dryRun))
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("newSender() error = %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

// TestADCSenderOnGCE stands in for a GCP VM with a fake metadata server
// (GCE_METADATA_HOST). The metadata package caches whether it's on GCE and
// the VM's project ID for the whole process, so this is the only test that
// reaches a working metadata server, with one server throughout. The VM is
// in project vm-project, so the check must go by the account's project.
func TestADCSenderOnGCE(t *testing.T) {
	var tokenStatus atomic.Int32
	var email atomic.Pointer[string]
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Metadata-Flavor") != "Google" {
			t.Errorf("metadata request without Metadata-Flavor: Google")
		}
		switch r.URL.Path {
		case "/computeMetadata/v1/project/project-id":
			_, _ = w.Write([]byte("vm-project"))
		case "/computeMetadata/v1/instance/service-accounts/default/email":
			if e := *email.Load(); e != "" {
				_, _ = w.Write([]byte(e))
				return
			}
			http.NotFound(w, r)
		case "/computeMetadata/v1/instance/service-accounts/default/token":
			if r.URL.Query().Get("scopes") != fcmScope {
				t.Errorf("token scopes = %q, want %q", r.URL.Query().Get("scopes"), fcmScope)
			}
			if s := int(tokenStatus.Load()); s != http.StatusOK {
				w.WriteHeader(s)
				return
			}
			_, _ = w.Write([]byte(`{"access_token":"tok","token_type":"Bearer","expires_in":3600}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	noADC(t)
	t.Setenv("GCE_METADATA_HOST", strings.TrimPrefix(srv.URL, "http://"))
	cfg := Config{UseADC: true, FirebaseProjectID: "p", CredentialsFile: emptyFile(t), FCMEndpoint: defaultFCMEndpoint}
	const account = "pulsesync-alerts@p.iam.gserviceaccount.com"
	for _, tc := range []struct {
		name    string
		email   string
		status  int32
		wantErr string // "" means it starts and pushes for real
	}{
		{"an account of the Firebase project, on a VM in another", account, http.StatusOK, ""},
		{"rate limited at startup", account, http.StatusTooManyRequests, ""},
		{"no service account attached", "", http.StatusOK, "no service account is attached to the VM"},
		{"the Compute Engine default account", "123-compute@developer.gserviceaccount.com", http.StatusOK, "not the Compute Engine default account"},
		{"an account of another project", "pulsesync-alerts@other.iam.gserviceaccount.com", http.StatusOK, `are for project "other", not FIREBASE_PROJECT_ID "p"`},
		{"token not defined", account, http.StatusNotFound, "Google refused the application default credentials"},
		{"token refused", account, http.StatusForbidden, "Google refused the application default credentials"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			email.Store(&tc.email)
			tokenStatus.Store(tc.status)
			s, err := newSender(t.Context(), cfg, newMetrics(), slog.New(slog.DiscardHandler))
			if tc.wantErr == "" {
				if err != nil || isDryRun(s) {
					t.Fatalf("newSender() = %T, %v; want an FCM client", s, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("newSender() error = %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestMetadataRefusalsAreServiceLevel(t *testing.T) {
	for _, tc := range []struct {
		err          error
		code         string
		serviceLevel bool
	}{
		{metadata.NotDefinedError("instance/service-accounts/default/token"), "token_refused", true},
		{&metadata.Error{Code: http.StatusForbidden}, "token_refused", true},
		{&metadata.Error{Code: http.StatusServiceUnavailable}, "transport", false},
		{&metadata.Error{Code: http.StatusTooManyRequests}, "transport", false},
		{&oauth2.RetrieveError{Response: &http.Response{StatusCode: http.StatusTooManyRequests}}, "transport", false},
	} {
		if se := tokenError(tc.err); se.code != tc.code || se.serviceLevel != tc.serviceLevel || !se.retryable {
			t.Errorf("tokenError(%v) = %+v, want %s, service-level %v, retryable", tc.err, se, tc.code, tc.serviceLevel)
		}
	}
}
