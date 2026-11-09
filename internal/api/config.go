package api

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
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
}

// projectIDPattern is Firebase's (Google Cloud's) project ID format.
var projectIDPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{4,28}[a-z0-9]$`)

// LoadConfig reads the API's settings.
func LoadConfig() (Config, error) {
	cfg := Config{
		Addr:              env("API_ADDR", ":8082"),
		MetricsAddr:       env("API_METRICS_ADDR", ":9104"),
		DatabaseURL:       config.Secret(os.Getenv("DATABASE_URL")),
		KafkaBrokers:      strings.Split(env("KAFKA_BROKERS", "kafka:9092"), ","),
		FirebaseProjectID: env("FIREBASE_PROJECT_ID", ""),
		LiveOrigins:       strings.Split(env("API_LIVE_ORIGINS", "localhost:5173,127.0.0.1:5173"), ","),
	}
	if len(cfg.DatabaseURL) == 0 {
		return Config{}, errors.New("api: DATABASE_URL is required")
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
	v := env("API_MAX_SKEW", "5m")
	var err error
	if cfg.MaxSkew, err = time.ParseDuration(v); err != nil || cfg.MaxSkew < time.Second || cfg.MaxSkew > time.Hour {
		return Config{}, fmt.Errorf("api: API_MAX_SKEW must be a duration from 1s to 1h such as 5m, got %q", v)
	}
	return cfg, nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
