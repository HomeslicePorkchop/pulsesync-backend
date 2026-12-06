package workers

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

// Config holds the stream workers' own settings, read from the environment.
// The defaults suit the docker-compose stack in infra/.
type Config struct {
	// MetricsAddr is where /metrics and /healthz are served
	// (WORKERS_METRICS_ADDR).
	MetricsAddr string
	// KafkaBrokers are the seed brokers (KAFKA_BROKERS, comma-separated).
	KafkaBrokers []string
	// Kafka is the service's Kafka user and TLS settings (KAFKA_SASL_*,
	// KAFKA_TLS_CA_FILE).
	Kafka kafkaauth.Config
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
	// DatabaseURL is the Postgres connection string the thresholds are read
	// from (DATABASE_URL). It carries a password, so it never prints.
	DatabaseURL config.Secret
	// ThresholdsRefresh is how often the thresholds table is reloaded
	// (WORKERS_THRESHOLDS_REFRESH, 1s to 10m).
	ThresholdsRefresh time.Duration
	// ThresholdsCacheMaxAge is the oldest the thresholds cached in Redis may
	// be for a worker to start from them while the database is down
	// (WORKERS_THRESHOLDS_CACHE_MAX_AGE, 1m to 720h; #84).
	ThresholdsCacheMaxAge time.Duration
	// AlertMaxAge is the oldest a frame may be (since ingest accepted it) to
	// raise an alert (WORKERS_ALERT_MAX_AGE, 1s to 1h). Older frames, from a
	// backlog, are windowed but not alerted on.
	AlertMaxAge time.Duration
	// AlertClearAfter is how long a condition stays open without a breaching
	// frame; until then repeat breaches are suppressed
	// (WORKERS_ALERT_CLEAR_AFTER, 1s to 1h).
	AlertClearAfter time.Duration
	// AlertRenotify is how often a condition that stays open alerts again
	// (WORKERS_ALERT_RENOTIFY, 1s to 24h), so a lasting or worsening
	// condition is never silent for long. A disconnected device alerts again
	// as often.
	AlertRenotify time.Duration
	// HeartbeatTimeout is how long a device may send nothing before it's
	// flagged as disconnected (WORKERS_HEARTBEAT_TIMEOUT, 1s to 1h).
	HeartbeatTimeout time.Duration
	// HeartbeatInterval is how often each worker sweeps for silent devices
	// (WORKERS_HEARTBEAT_INTERVAL, 100ms to 1m). A device is flagged at most
	// this long after its timeout.
	HeartbeatInterval time.Duration
	// HeartbeatMaxLag is how long the heartbeat sweep waits for the workers
	// to catch up before it goes by that long before now, risking false
	// alarms rather than missing real ones (WORKERS_HEARTBEAT_MAX_LAG, 10s
	// to 1h; #100).
	HeartbeatMaxLag time.Duration
}

// LoadConfig reads the workers' settings.
func LoadConfig() (Config, error) {
	cfg := Config{
		MetricsAddr:   env("WORKERS_METRICS_ADDR", ":9103"),
		KafkaBrokers:  strings.Split(env("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"), ","),
		Group:         env("WORKERS_GROUP", "workers"),
		RedisAddr:     env("REDIS_ADDR", "redis:6379"),
		RedisPassword: config.Secret(os.Getenv("REDIS_PASSWORD")),
		DatabaseURL:   config.Secret(os.Getenv("DATABASE_URL")),
	}
	if len(cfg.RedisPassword) == 0 {
		return Config{}, errors.New("workers: REDIS_PASSWORD is required")
	}
	if len(cfg.DatabaseURL) == 0 {
		return Config{}, errors.New("workers: DATABASE_URL is required")
	}
	var err error
	if cfg.Kafka, err = kafkaauth.LoadConfig(); err != nil {
		return Config{}, fmt.Errorf("workers: %w", err)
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
	for _, d := range []struct {
		dst      *time.Duration
		key, def string
		max      time.Duration
	}{
		{&cfg.MaxSkew, "WORKERS_MAX_SKEW", "5m", time.Hour},
		{&cfg.ThresholdsRefresh, "WORKERS_THRESHOLDS_REFRESH", "30s", 10 * time.Minute},
		{&cfg.AlertMaxAge, "WORKERS_ALERT_MAX_AGE", "30s", time.Hour},
		{&cfg.AlertClearAfter, "WORKERS_ALERT_CLEAR_AFTER", "60s", time.Hour},
		{&cfg.AlertRenotify, "WORKERS_ALERT_RENOTIFY", "5m", 24 * time.Hour},
		{&cfg.HeartbeatTimeout, "WORKERS_HEARTBEAT_TIMEOUT", "5s", time.Hour},
	} {
		v = env(d.key, d.def)
		if *d.dst, err = time.ParseDuration(v); err != nil || *d.dst < time.Second || *d.dst > d.max {
			return Config{}, fmt.Errorf("workers: %s must be a duration from 1s to %s such as %s, got %q", d.key, d.max, d.def, v)
		}
	}
	// Well over the time a crashed worker's partitions take to be taken over
	// (the 2 s Kafka session timeout and the rebalance, kafkagroup), with room
	// for a rebalance waiting on the other workers' batches: any less, and
	// every crash falls back.
	v = env("WORKERS_HEARTBEAT_MAX_LAG", "30s")
	if cfg.HeartbeatMaxLag, err = time.ParseDuration(v); err != nil || cfg.HeartbeatMaxLag < 10*time.Second || cfg.HeartbeatMaxLag > time.Hour {
		return Config{}, fmt.Errorf("workers: WORKERS_HEARTBEAT_MAX_LAG must be a duration from 10s to 1h such as 30s, got %q", v)
	}
	v = env("WORKERS_THRESHOLDS_CACHE_MAX_AGE", "24h")
	if cfg.ThresholdsCacheMaxAge, err = time.ParseDuration(v); err != nil || cfg.ThresholdsCacheMaxAge < time.Minute || cfg.ThresholdsCacheMaxAge > 720*time.Hour {
		return Config{}, fmt.Errorf("workers: WORKERS_THRESHOLDS_CACHE_MAX_AGE must be a duration from 1m to 720h such as 24h, got %q", v)
	}
	v = env("WORKERS_HEARTBEAT_INTERVAL", "1s")
	if cfg.HeartbeatInterval, err = time.ParseDuration(v); err != nil || cfg.HeartbeatInterval < 100*time.Millisecond || cfg.HeartbeatInterval > time.Minute {
		return Config{}, fmt.Errorf("workers: WORKERS_HEARTBEAT_INTERVAL must be a duration from 100ms to 1m such as 1s, got %q", v)
	}
	return cfg, nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}
