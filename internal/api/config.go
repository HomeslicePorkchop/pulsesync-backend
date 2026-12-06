package api

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth"
)

// Config holds the API's own settings, read from the environment. The
// defaults suit the docker-compose stack in infra/.
type Config struct {
	// Addr is where the REST API and the live feed are served (API_ADDR).
	Addr string
	// MetricsAddr is where /metrics and /healthz are served (API_METRICS_ADDR).
	MetricsAddr string
	// DatabaseURL is the Postgres connection string (DATABASE_URL). It
	// carries a password, so it never prints.
	DatabaseURL config.Secret
	// KafkaBrokers are the seed brokers the live feed reads from
	// (KAFKA_BROKERS, comma-separated).
	KafkaBrokers []string
	// Kafka is the service's Kafka user and TLS settings (KAFKA_SASL_*,
	// KAFKA_TLS_CA_FILE).
	Kafka kafkaauth.Config
	// FirebaseProjectID is the Firebase project whose ID tokens are accepted
	// (FIREBASE_PROJECT_ID).
	FirebaseProjectID string
	// MaxSkew is how far a frame's sent_at may be from its ingested_at
	// (API_MAX_SKEW, at most 1h). Compose sets it from TELEMETRY_MAX_SKEW, like
	// ingest's.
	MaxSkew time.Duration
	// LiveOrigins are the browser origins (host patterns such as
	// localhost:5173) allowed to open the live feed besides the API's own
	// (API_LIVE_ORIGINS, comma-separated). Clients that send no Origin, such
	// as the mobile app, are always allowed; the token authenticates them.
	LiveOrigins []string
	// AlertClearAfter and AlertRenotify are the stream workers'
	// WORKERS_ALERT_CLEAR_AFTER and WORKERS_ALERT_RENOTIFY (API_ALERT_CLEAR_AFTER,
	// 1s to 1h, and API_ALERT_RENOTIFY, 1s to 24h), which compose passes on.
	// They bound how far back the live feed reads alerts to find the
	// conditions open when it starts (see OpenAlertsLookback).
	AlertClearAfter time.Duration
	AlertRenotify   time.Duration
}

// OpenAlertsLookback is how far back the live feed reads the alerts and
// clears topics at startup, and how long it keeps a condition with no newer
// alert open. An open condition has had a breach within AlertClearAfter, and
// alerts again on a breach AlertRenotify after its last alert, so its latest
// alert is newer than the two together; a minute more covers publish delays.
func (c Config) OpenAlertsLookback() time.Duration {
	return c.AlertRenotify + c.AlertClearAfter + time.Minute
}

// projectIDPattern is Firebase's (Google Cloud's) project ID format.
var projectIDPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{4,28}[a-z0-9]$`)

// LoadConfig reads the API's settings.
func LoadConfig() (Config, error) {
	cfg := Config{
		Addr:              env("API_ADDR", ":8082"),
		MetricsAddr:       env("API_METRICS_ADDR", ":9104"),
		DatabaseURL:       config.Secret(os.Getenv("DATABASE_URL")),
		KafkaBrokers:      strings.Split(env("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"), ","),
		FirebaseProjectID: env("FIREBASE_PROJECT_ID", ""),
		LiveOrigins:       strings.Split(env("API_LIVE_ORIGINS", "localhost:5173,127.0.0.1:5173"), ","),
	}
	if len(cfg.DatabaseURL) == 0 {
		return Config{}, errors.New("api: DATABASE_URL is required")
	}
	var err error
	if cfg.Kafka, err = kafkaauth.LoadConfig(); err != nil {
		return Config{}, fmt.Errorf("api: %w", err)
	}
	if !projectIDPattern.MatchString(cfg.FirebaseProjectID) {
		return Config{}, fmt.Errorf("api: FIREBASE_PROJECT_ID must be a Firebase project ID such as pulsesync-48c25, got %q", cfg.FirebaseProjectID)
	}
	for _, o := range cfg.LiveOrigins {
		// coder/websocket matches these with path.Match, where ?, [ and \
		// are wildcards or escapes too.
		if o == "" || strings.ContainsAny(o, `*?[]\`) {
			return Config{}, fmt.Errorf("api: API_LIVE_ORIGINS must list origin hosts such as localhost:5173, without wildcards, got %q", strings.Join(cfg.LiveOrigins, ","))
		}
	}
	for _, d := range []struct {
		dst      *time.Duration
		key, def string
		max      time.Duration
		maxText  string
	}{
		{&cfg.MaxSkew, "API_MAX_SKEW", "5m", time.Hour, "1h"},
		{&cfg.AlertClearAfter, "API_ALERT_CLEAR_AFTER", "60s", time.Hour, "1h"},
		{&cfg.AlertRenotify, "API_ALERT_RENOTIFY", "5m", 24 * time.Hour, "24h"},
	} {
		v := env(d.key, d.def)
		var err error
		if *d.dst, err = time.ParseDuration(v); err != nil || *d.dst < time.Second || *d.dst > d.max {
			return Config{}, fmt.Errorf("api: %s must be a duration from 1s to %s such as %s, got %q", d.key, d.maxText, d.def, v)
		}
	}
	return cfg, nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
