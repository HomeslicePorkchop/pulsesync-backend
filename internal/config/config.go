// Package config loads the settings shared by every PulseSync service from
// environment variables.
package config

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// Config holds the settings common to all services. Service-specific
// settings are added by each service on top of this.
type Config struct {
	// Service is the name of the running service, e.g. "ingest".
	Service string
	// LogLevel is parsed from LOG_LEVEL (debug, info, warn, error).
	// It defaults to info.
	LogLevel slog.Level
	// LogHashKey is read from LOG_HASH_KEY and keys the hashes that replace
	// patient and device IDs in logs. Empty means a random key per process.
	LogHashKey Secret
}

// Secret holds a sensitive value. It prints, marshals and logs as
// [REDACTED], so logging or formatting a Config never exposes it.
type Secret []byte

const redacted = "[REDACTED]"

// String implements fmt.Stringer.
func (s Secret) String() string { return redacted }

// GoString implements fmt.GoStringer, so %#v doesn't print the bytes.
func (s Secret) GoString() string { return redacted }

// LogValue implements slog.LogValuer.
func (s Secret) LogValue() slog.Value { return slog.StringValue(redacted) }

// MarshalJSON implements json.Marshaler.
func (s Secret) MarshalJSON() ([]byte, error) { return []byte(`"` + redacted + `"`), nil }

// MinLogHashKeyLen is the minimum length of LOG_HASH_KEY.
const MinLogHashKeyLen = 32

// Load reads the common configuration for the named service.
func Load(service string) (Config, error) {
	cfg := Config{Service: service, LogLevel: slog.LevelInfo}

	if v, ok := os.LookupEnv("LOG_LEVEL"); ok && strings.TrimSpace(v) != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(strings.TrimSpace(v))); err != nil {
			return Config{}, fmt.Errorf("config: invalid LOG_LEVEL %q: %w", v, err)
		}
	}

	if v := os.Getenv("LOG_HASH_KEY"); v != "" {
		if len(v) < MinLogHashKeyLen {
			return Config{}, fmt.Errorf("config: LOG_HASH_KEY must be at least %d characters", MinLogHashKeyLen)
		}
		cfg.LogHashKey = Secret(v)
	}

	return cfg, nil
}
