package ingest

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth"
)

// Config holds the ingest service's own settings, read from the environment.
// The defaults suit the docker-compose stack in infra/.
type Config struct {
	// Addr is where POST /v1/telemetry is served (INGEST_ADDR).
	Addr string
	// MetricsAddr is where /metrics and /healthz are served
	// (INGEST_METRICS_ADDR), separately so the gateway never routes to them.
	MetricsAddr string
	// KafkaBrokers are the seed brokers (KAFKA_BROKERS, comma-separated).
	KafkaBrokers []string
	// Kafka is the service's Kafka user and TLS settings (KAFKA_SASL_*,
	// KAFKA_TLS_CA_FILE).
	Kafka kafkaauth.Config
	// DatabaseURL is the Postgres connection string for the device registry
	// (DATABASE_URL). It carries a password, so it never prints.
	DatabaseURL config.Secret
	// MaxSkew is how far sent_at may be from the server clock (INGEST_MAX_SKEW).
	MaxSkew time.Duration
	// RegistryRefresh is how often the device registry is reloaded
	// (INGEST_REGISTRY_REFRESH).
	RegistryRefresh time.Duration
	// RegistryMaxAge is how old the device registry may get, while reloads
	// fail, before ingest rejects every frame (INGEST_REGISTRY_MAX_AGE; #84).
	// It must be longer than RegistryRefresh.
	RegistryMaxAge time.Duration
	// GatewayKey is the key Kong adds to every request it forwards, in
	// gatewayHeader (INGEST_GATEWAY_KEY). Requests without it didn't come
	// through Kong's fleet key check, so they're refused (#80).
	GatewayKey config.Secret
	// Drain is how long ingest keeps serving after it's told to stop, while
	// its /healthz answers 503, before it closes its connections
	// (INGEST_DRAIN, 0 to 1m; #138). Kong takes it out of the rotation
	// after two failed probes 5 s apart (up to about 10 s), so it no longer
	// sends a request on a kept-alive connection ingest is about to close,
	// which it would answer with 502. The default applies everywhere, so
	// set 0s to stop at once where no Kong is in front, as when running
	// ingest by hand.
	Drain time.Duration
}

// minGatewayKeyLen is the shortest INGEST_GATEWAY_KEY accepted, as for
// Kong's fleet keys.
const minGatewayKeyLen = 32

// LoadConfig reads the ingest settings.
func LoadConfig() (Config, error) {
	cfg := Config{
		Addr:         env("INGEST_ADDR", ":8081"),
		MetricsAddr:  env("INGEST_METRICS_ADDR", ":9101"),
		KafkaBrokers: strings.Split(env("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"), ","),
		DatabaseURL:  config.Secret(os.Getenv("DATABASE_URL")),
		GatewayKey:   config.Secret(os.Getenv("INGEST_GATEWAY_KEY")),
	}
	if len(cfg.DatabaseURL) == 0 {
		return Config{}, errors.New("ingest: DATABASE_URL is required")
	}
	// The same rule render.sh applies for Kong, so ingest never starts with a
	// key Kong couldn't have been given.
	if len(cfg.GatewayKey) < minGatewayKeyLen || !alphanumeric(cfg.GatewayKey) {
		return Config{}, fmt.Errorf("ingest: INGEST_GATEWAY_KEY must be set, at least %d letters and digits", minGatewayKeyLen)
	}
	var err error
	if cfg.Kafka, err = kafkaauth.LoadConfig(); err != nil {
		return Config{}, fmt.Errorf("ingest: %w", err)
	}
	if cfg.MaxSkew, err = duration("INGEST_MAX_SKEW", 5*time.Minute); err != nil {
		return Config{}, err
	}
	if cfg.RegistryRefresh, err = duration("INGEST_REGISTRY_REFRESH", 30*time.Second); err != nil {
		return Config{}, err
	}
	if cfg.RegistryMaxAge, err = duration("INGEST_REGISTRY_MAX_AGE", 5*time.Minute); err != nil {
		return Config{}, err
	}
	v := strings.TrimSpace(os.Getenv("INGEST_DRAIN"))
	if v == "" {
		cfg.Drain = 15 * time.Second
	} else if cfg.Drain, err = time.ParseDuration(v); err != nil || cfg.Drain < 0 || cfg.Drain > time.Minute {
		return Config{}, fmt.Errorf("ingest: INGEST_DRAIN must be a duration from 0s to 1m such as 15s, got %q", v)
	}
	if cfg.RegistryMaxAge <= cfg.RegistryRefresh {
		return Config{}, fmt.Errorf("ingest: INGEST_REGISTRY_MAX_AGE (%s) must be longer than INGEST_REGISTRY_REFRESH (%s)", cfg.RegistryMaxAge, cfg.RegistryRefresh)
	}
	return cfg, nil
}

func alphanumeric(b []byte) bool {
	for _, c := range b {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func duration(key string, def time.Duration) (time.Duration, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("ingest: %s must be a positive duration such as 30s, got %q", key, v)
	}
	return d, nil
}
