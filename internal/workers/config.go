package workers

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

// Config holds the stream workers' own settings, read from the environment.
// The defaults suit the docker-compose stack in infra/.
type Config struct {
	// MetricsAddr is where /metrics and /healthz are served
	// (WORKERS_METRICS_ADDR).
	MetricsAddr string
	// KafkaBrokers are the seed brokers (KAFKA_BROKERS, comma-separated).
	KafkaBrokers []string
	// Group is the Kafka consumer group (WORKERS_GROUP). Every worker in the
	// group shares the telemetry partitions.
	Group string
	// RedisAddr is the Redis server's host:port (REDIS_ADDR).
	RedisAddr string
	// RedisPassword is Redis's password (REDIS_PASSWORD). It never prints.
	RedisPassword config.Secret
	// BatchSize is the most frames handled per poll (WORKERS_BATCH_SIZE).
	BatchSize int
	// Window is how much history each patient's window keeps
	// (WORKERS_WINDOW, 1s to 10m). Rules can't look back further.
	Window time.Duration
	// MaxSkew is how far a frame's sent_at may be from its ingested_at
	// (WORKERS_MAX_SKEW, at most 1h). It must match ingest's INGEST_MAX_SKEW;
	// compose sets both from TELEMETRY_MAX_SKEW.
	MaxSkew time.Duration
}

// LoadConfig reads the workers' settings.
func LoadConfig() (Config, error) {
	cfg := Config{
		MetricsAddr:   env("WORKERS_METRICS_ADDR", ":9103"),
		KafkaBrokers:  strings.Split(env("KAFKA_BROKERS", "kafka:9092"), ","),
		Group:         env("WORKERS_GROUP", "workers"),
		RedisAddr:     env("REDIS_ADDR", "redis:6379"),
		RedisPassword: config.Secret(os.Getenv("REDIS_PASSWORD")),
	}
	if len(cfg.RedisPassword) == 0 {
		return Config{}, errors.New("workers: REDIS_PASSWORD is required")
	}
	v := env("WORKERS_BATCH_SIZE", "1000")
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 10_000 {
		return Config{}, fmt.Errorf("workers: WORKERS_BATCH_SIZE must be a whole number from 1 to 10000, got %q", v)
	}
	cfg.BatchSize = n
	v = env("WORKERS_WINDOW", "60s")
	// The cap bounds Redis memory: each window holds up to maxRate readings
	// per second of its length.
	if cfg.Window, err = time.ParseDuration(v); err != nil || cfg.Window < time.Second || cfg.Window > 10*time.Minute {
		return Config{}, fmt.Errorf("workers: WORKERS_WINDOW must be a duration from 1s to 10m such as 60s, got %q", v)
	}
	v = env("WORKERS_MAX_SKEW", "5m")
	if cfg.MaxSkew, err = time.ParseDuration(v); err != nil || cfg.MaxSkew < time.Second || cfg.MaxSkew > time.Hour {
		return Config{}, fmt.Errorf("workers: WORKERS_MAX_SKEW must be a duration from 1s to 1h such as 5m, got %q", v)
	}
	return cfg, nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
