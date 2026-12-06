package persist

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth"
)

// Config holds the persist service's own settings, read from the
// environment. The defaults suit the docker-compose stack in infra/.
type Config struct {
	// MetricsAddr is where /metrics and /healthz are served
	// (PERSIST_METRICS_ADDR).
	MetricsAddr string
	// KafkaBrokers are the seed brokers (KAFKA_BROKERS, comma-separated).
	KafkaBrokers []string
	// Kafka is the service's Kafka user and TLS settings (KAFKA_SASL_*,
	// KAFKA_TLS_CA_FILE).
	Kafka kafkaauth.Config
	// Group is the Kafka consumer group (PERSIST_GROUP). Every persist
	// instance in the group shares the telemetry partitions.
	Group string
	// AlertsGroup is the consumer group for the alerts topic
	// (PERSIST_ALERTS_GROUP). Every persist instance in it shares the alerts
	// partitions.
	AlertsGroup string
	// DatabaseURL is the Postgres connection string (DATABASE_URL). It
	// carries a password, so it never prints.
	DatabaseURL config.Secret
	// BatchSize is the most records written in one insert
	// (PERSIST_BATCH_SIZE), for each topic.
	BatchSize int
	// MaxSkew is how far a frame's sent_at may be from its ingested_at
	// (PERSIST_MAX_SKEW, at most 1h). It must match ingest's INGEST_MAX_SKEW;
	// compose sets both from TELEMETRY_MAX_SKEW.
	MaxSkew time.Duration
	// UnhealthyAfter is how long inserts may keep failing before /healthz
	// reports the service unhealthy (PERSIST_UNHEALTHY_AFTER, 10s to 1h; #84).
	UnhealthyAfter time.Duration
}

// LoadConfig reads the persist settings.
func LoadConfig() (Config, error) {
	cfg := Config{
		MetricsAddr:  env("PERSIST_METRICS_ADDR", ":9102"),
		KafkaBrokers: strings.Split(env("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"), ","),
		Group:        env("PERSIST_GROUP", "persist"),
		AlertsGroup:  env("PERSIST_ALERTS_GROUP", "persist-alerts"),
		DatabaseURL:  config.Secret(os.Getenv("DATABASE_URL")),
	}
	if cfg.AlertsGroup == cfg.Group {
		return Config{}, errors.New("persist: PERSIST_ALERTS_GROUP must differ from PERSIST_GROUP")
	}
	if len(cfg.DatabaseURL) == 0 {
		return Config{}, errors.New("persist: DATABASE_URL is required")
	}
	var err error
	if cfg.Kafka, err = kafkaauth.LoadConfig(); err != nil {
		return Config{}, fmt.Errorf("persist: %w", err)
	}
	v := env("PERSIST_BATCH_SIZE", "1000")
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 10_000 {
		return Config{}, fmt.Errorf("persist: PERSIST_BATCH_SIZE must be a whole number from 1 to 10000, got %q", v)
	}
	cfg.BatchSize = n
	v = env("PERSIST_MAX_SKEW", "5m")
	// The cap bounds how far apart in time (and so across how many chunks) one
	// batch's frames can be.
	if cfg.MaxSkew, err = time.ParseDuration(v); err != nil || cfg.MaxSkew <= 0 || cfg.MaxSkew > time.Hour {
		return Config{}, fmt.Errorf("persist: PERSIST_MAX_SKEW must be a duration from 1s to 1h such as 5m, got %q", v)
	}
	v = env("PERSIST_UNHEALTHY_AFTER", "2m")
	if cfg.UnhealthyAfter, err = time.ParseDuration(v); err != nil || cfg.UnhealthyAfter < 10*time.Second || cfg.UnhealthyAfter > time.Hour {
		return Config{}, fmt.Errorf("persist: PERSIST_UNHEALTHY_AFTER must be a duration from 10s to 1h such as 2m, got %q", v)
	}
	return cfg, nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
