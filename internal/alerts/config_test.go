package alerts

import (
	"fmt"
	"testing"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn/redisconntest"
)

// TestDedupeCoversMaxAge checks the service refuses a dedupe window shorter
// than the max age plus a minute, in which an alert read again could be
// pushed twice.
func TestDedupeCoversMaxAge(t *testing.T) {
	for dedupe, ok := range map[string]bool{"7m": true, "6m59s": false, "6m": false} {
		t.Setenv("REDIS_PASSWORD", "x")
		t.Setenv("REDIS_TLS_CA_FILE", redisconntest.CAFile(t))
		t.Setenv("DATABASE_URL", "postgres://x")
		t.Setenv("FIREBASE_PROJECT_ID", "p")
		t.Setenv("KAFKA_SASL_USERNAME", "alerts")
		t.Setenv("KAFKA_SASL_PASSWORD", "x")
		t.Setenv("KAFKA_TLS_CA_FILE", "/ca.pem")
		t.Setenv("ALERTS_DEDUPE_FOR", dedupe)
		if _, err := LoadConfig(); (err == nil) != ok {
			t.Errorf("ALERTS_DEDUPE_FOR=%s with the default renotify: %v, want ok %v", dedupe, err, ok)
		}
	}
}

// TestMaxAlertAge checks the max age follows ALERTS_ALERT_RENOTIFY, the
// workers' renotify interval, plus a minute, and that it's bounded (#119).
func TestMaxAlertAge(t *testing.T) {
	for v, want := range map[string]time.Duration{"": 6 * time.Minute, "90s": 150 * time.Second, "0s": 0, "25h": 0, "soon": 0} {
		t.Setenv("REDIS_PASSWORD", "x")
		t.Setenv("REDIS_TLS_CA_FILE", redisconntest.CAFile(t))
		t.Setenv("DATABASE_URL", "postgres://x")
		t.Setenv("FIREBASE_PROJECT_ID", "p")
		t.Setenv("KAFKA_SASL_USERNAME", "alerts")
		t.Setenv("KAFKA_SASL_PASSWORD", "x")
		t.Setenv("KAFKA_TLS_CA_FILE", "/ca.pem")
		t.Setenv("ALERTS_ALERT_RENOTIFY", v)
		cfg, err := LoadConfig()
		if want == 0 {
			if err == nil {
				t.Errorf("ALERTS_ALERT_RENOTIFY=%q: no error", v)
			}
			continue
		}
		if err != nil || cfg.MaxAlertAge() != want {
			t.Errorf("ALERTS_ALERT_RENOTIFY=%q: max age %v, %v; want %v", v, cfg.MaxAlertAge(), err, want)
		}
	}
}

// TestFCMCredentialsSetting checks application default credentials are used
// only when FCM_CREDENTIALS=adc asks for them (#146), and any other value is
// refused rather than taken as no.
func TestFCMCredentialsSetting(t *testing.T) {
	for _, tc := range []struct{ v, want string }{
		{"", "key file"}, {" adc ", "adc"}, {"ADC", "error"}, {"true", "error"}, {"file", "error"},
	} {
		t.Run(fmt.Sprintf("%q", tc.v), func(t *testing.T) {
			v, want := tc.v, tc.want
			t.Setenv("REDIS_PASSWORD", "x")
			t.Setenv("REDIS_TLS_CA_FILE", redisconntest.CAFile(t))
			t.Setenv("DATABASE_URL", "postgres://x")
			t.Setenv("FIREBASE_PROJECT_ID", "p")
			t.Setenv("KAFKA_SASL_USERNAME", "alerts")
			t.Setenv("KAFKA_SASL_PASSWORD", "x")
			t.Setenv("KAFKA_TLS_CA_FILE", "/ca.pem")
			t.Setenv("FCM_CREDENTIALS", v)
			cfg, err := LoadConfig()
			switch {
			case want == "error" && err == nil:
				t.Errorf("FCM_CREDENTIALS=%q: no error", v)
			case want != "error" && (err != nil || cfg.UseADC != (want == "adc")):
				t.Errorf("FCM_CREDENTIALS=%q: UseADC %v, %v; want %s", v, cfg.UseADC, err, want)
			}
		})
	}
}

func TestCheckEndpoint(t *testing.T) {
	for endpoint, ok := range map[string]bool{
		"https://fcm.googleapis.com":      true,
		"https://fcm.googleapis.com/":     true,
		"http://127.0.0.1:41234":          true,
		"http://localhost:8080":           true,
		"http://[::1]:8080":               true,
		"http://fcm.googleapis.com":       false,
		"http://10.0.0.5:8080":            false,
		"ftp://fcm.googleapis.com":        false,
		"https://user:pw@fcm.example.com": false,
		"https://fcm.googleapis.com/v1":   false,
		"https://fcm.googleapis.com/?x=1": false,
		"fcm.googleapis.com":              false,
		"":                                false,
	} {
		if err := checkEndpoint(endpoint); (err == nil) != ok {
			t.Errorf("checkEndpoint(%q) = %v, want ok %v", endpoint, err, ok)
		}
	}
}
