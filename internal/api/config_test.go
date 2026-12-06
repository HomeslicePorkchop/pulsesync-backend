package api

import (
	"slices"
	"testing"
	"time"
)

func TestLoadConfig(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:p@db/x")
	t.Setenv("KAFKA_SASL_USERNAME", "svc")
	t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
	t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
	t.Setenv("FIREBASE_PROJECT_ID", "pulsesync-48c25")
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8082" || cfg.MetricsAddr != ":9104" || cfg.MaxSkew != 5*time.Minute ||
		cfg.AlertClearAfter != time.Minute || cfg.AlertRenotify != 5*time.Minute || cfg.OpenAlertsLookback() != 7*time.Minute ||
		!slices.Equal(cfg.KafkaBrokers, []string{"kafka-1:9092", "kafka-2:9092", "kafka-3:9092"}) || !slices.Equal(cfg.LiveOrigins, []string{"localhost:5173", "127.0.0.1:5173"}) {
		t.Errorf("defaults = %+v", cfg)
	}
	if s := cfg.DatabaseURL.String(); s != "[REDACTED]" {
		t.Errorf("DATABASE_URL prints as %q", s)
	}
}

func TestLoadConfigRejectsBadValues(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"no database":       {"DATABASE_URL": ""},
		"no project":        {"FIREBASE_PROJECT_ID": ""},
		"bad project":       {"FIREBASE_PROJECT_ID": "Not A Project"},
		"wildcard origin":   {"API_LIVE_ORIGINS": "*"},
		"empty origin":      {"API_LIVE_ORIGINS": "localhost:5173,"},
		"glob origin":       {"API_LIVE_ORIGINS": "localhost:517?"},
		"class origin":      {"API_LIVE_ORIGINS": "localhost:[0-9]173"},
		"skew too long":     {"API_MAX_SKEW": "2h"},
		"skew not duration": {"API_MAX_SKEW": "5"},
		"clear too short":   {"API_ALERT_CLEAR_AFTER": "500ms"},
		"renotify too long": {"API_ALERT_RENOTIFY": "25h"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://u:p@db/x")
			t.Setenv("KAFKA_SASL_USERNAME", "svc")
			t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
			t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
			t.Setenv("FIREBASE_PROJECT_ID", "pulsesync-48c25")
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := LoadConfig(); err == nil {
				t.Error("accepted")
			}
		})
	}
}
