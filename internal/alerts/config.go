package alerts

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth"
)

// defaultFCMEndpoint is FCM's HTTP v1 API.
const defaultFCMEndpoint = "https://fcm.googleapis.com"

// Config holds the alert service's own settings, read from the environment.
// The defaults suit the docker-compose stack in infra/.
type Config struct {
	// MetricsAddr is where /metrics and /healthz are served
	// (ALERTS_METRICS_ADDR).
	MetricsAddr string
	// KafkaBrokers are the seed brokers (KAFKA_BROKERS, comma-separated).
	KafkaBrokers []string
	// Kafka is the service's Kafka user and TLS settings (KAFKA_SASL_*,
	// KAFKA_TLS_CA_FILE).
	Kafka kafkaauth.Config
	// Group is the Kafka consumer group (ALERTS_GROUP). Every instance in the
	// group shares the alerts partitions.
	Group string
	// RedisAddr is the Redis server's host:port (REDIS_ADDR).
	RedisAddr string
	// RedisPassword is Redis's password (REDIS_PASSWORD). It never prints.
	RedisPassword config.Secret
	// DatabaseURL is the Postgres connection string the recipients are read
	// from (DATABASE_URL). It carries a password, so it never prints.
	DatabaseURL config.Secret
	// FirebaseProjectID is the Firebase project pushes are sent through
	// (FIREBASE_PROJECT_ID). The service account must belong to it.
	FirebaseProjectID string
	// CredentialsFile is the path of the Firebase service account's JSON key
	// (FCM_CREDENTIALS_FILE). Unset, or an empty file, means dry run: alerts
	// are consumed and deduplicated, and each push is logged and counted
	// instead of sent.
	CredentialsFile string
	// UseADC takes FCM access tokens from Google's application default
	// credentials instead of a key file (FCM_CREDENTIALS=adc, #146): on GCP,
	// the VM's attached service account, through the metadata server. It
	// must be asked for: on a developer's machine ADC can find their own
	// gcloud login, which mustn't be used without anyone noticing.
	UseADC bool
	// FCMEndpoint is FCM's base URL (FCM_ENDPOINT), changed only for tests.
	// Requests carry the service account's access token, so it must be
	// https, or http only to a loopback address.
	FCMEndpoint string
	// BatchSize is the most alerts handled per poll (ALERTS_BATCH_SIZE).
	BatchSize int
	// DedupeFor is how long a dispatched alert's ID is remembered, so a
	// redelivery isn't pushed again (ALERTS_DEDUPE_FOR, 1m to 7 days).
	DedupeFor time.Duration
	// AlertRenotify is the stream workers' WORKERS_ALERT_RENOTIFY
	// (ALERTS_ALERT_RENOTIFY, 1s to 24h), which compose passes on. It sets
	// how old an alert may be and still be pushed (see MaxAlertAge).
	AlertRenotify time.Duration
}

// MaxAlertAge is how long after its detected_at an alert is still pushed;
// older ones are dropped (#119). A condition that lasts alerts again
// AlertRenotify after its last alert, so a waiting backlog's latest alert
// for it is newer than that; a minute more covers publish delays and the
// workers' clock being behind.
func (c Config) MaxAlertAge() time.Duration {
	return c.AlertRenotify + time.Minute
}

// LoadConfig reads the alert service's settings.
func LoadConfig() (Config, error) {
	cfg := Config{
		MetricsAddr:       env("ALERTS_METRICS_ADDR", ":9105"),
		KafkaBrokers:      strings.Split(env("KAFKA_BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"), ","),
		Group:             env("ALERTS_GROUP", "alerts"),
		RedisAddr:         env("REDIS_ADDR", "redis:6379"),
		RedisPassword:     config.Secret(os.Getenv("REDIS_PASSWORD")),
		DatabaseURL:       config.Secret(os.Getenv("DATABASE_URL")),
		FirebaseProjectID: strings.TrimSpace(os.Getenv("FIREBASE_PROJECT_ID")),
		CredentialsFile:   strings.TrimSpace(os.Getenv("FCM_CREDENTIALS_FILE")),
		FCMEndpoint:       strings.TrimRight(env("FCM_ENDPOINT", defaultFCMEndpoint), "/"),
	}
	switch {
	case len(cfg.RedisPassword) == 0:
		return Config{}, errors.New("alerts: REDIS_PASSWORD is required")
	case len(cfg.DatabaseURL) == 0:
		return Config{}, errors.New("alerts: DATABASE_URL is required")
	case cfg.FirebaseProjectID == "":
		return Config{}, errors.New("alerts: FIREBASE_PROJECT_ID is required")
	}
	switch v := strings.TrimSpace(os.Getenv("FCM_CREDENTIALS")); v {
	case "":
	case "adc":
		cfg.UseADC = true
	default:
		return Config{}, fmt.Errorf("alerts: FCM_CREDENTIALS must be empty (use FCM_CREDENTIALS_FILE's key, or run dry) or adc, got %q", v)
	}
	var err error
	if cfg.Kafka, err = kafkaauth.LoadConfig(); err != nil {
		return Config{}, fmt.Errorf("alerts: %w", err)
	}
	if err := checkEndpoint(cfg.FCMEndpoint); err != nil {
		return Config{}, err
	}
	v := env("ALERTS_BATCH_SIZE", "100")
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > 1000 {
		return Config{}, fmt.Errorf("alerts: ALERTS_BATCH_SIZE must be a whole number from 1 to 1000, got %q", v)
	}
	cfg.BatchSize = n
	v = env("ALERTS_DEDUPE_FOR", "24h")
	if cfg.DedupeFor, err = time.ParseDuration(v); err != nil || cfg.DedupeFor < time.Minute || cfg.DedupeFor > 7*24*time.Hour {
		return Config{}, fmt.Errorf("alerts: ALERTS_DEDUPE_FOR must be a duration from 1m to 168h such as 24h, got %q", v)
	}
	v = env("ALERTS_ALERT_RENOTIFY", "5m")
	if cfg.AlertRenotify, err = time.ParseDuration(v); err != nil || cfg.AlertRenotify < time.Second || cfg.AlertRenotify > 24*time.Hour {
		return Config{}, fmt.Errorf("alerts: ALERTS_ALERT_RENOTIFY must be a duration from 1s to 24h such as 5m, got %q", v)
	}
	// An alert read again after its dedupe key expired, but young enough to
	// push, would be pushed twice. The key is set after detection, by the
	// alert service's clock, so a minute more covers the workers' clock
	// being ahead.
	if least := cfg.MaxAlertAge() + time.Minute; cfg.DedupeFor < least {
		return Config{}, fmt.Errorf("alerts: ALERTS_DEDUPE_FOR (%v) must be at least ALERTS_ALERT_RENOTIFY plus two minutes (%v): longer than an alert may be old and still be pushed", cfg.DedupeFor, least)
	}
	return cfg, nil
}

func env(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// checkEndpoint refuses an FCM endpoint the access token shouldn't be sent
// to: anything but https, except http to a loopback address (tests).
func checkEndpoint(endpoint string) error {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" {
		return fmt.Errorf("alerts: FCM_ENDPOINT must be a base URL such as https://fcm.googleapis.com, got %q", endpoint)
	}
	switch u.Scheme {
	case "https":
		return nil
	case "http":
		if ip := net.ParseIP(u.Hostname()); u.Hostname() == "localhost" || (ip != nil && ip.IsLoopback()) {
			return nil
		}
	}
	return fmt.Errorf("alerts: FCM_ENDPOINT must be https (http only to a loopback address), got %q", endpoint)
}
