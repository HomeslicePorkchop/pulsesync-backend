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
}

// Load reads the common configuration for the named service.
func Load(service string) (Config, error) {
	cfg := Config{Service: service, LogLevel: slog.LevelInfo}

	if v, ok := os.LookupEnv("LOG_LEVEL"); ok && strings.TrimSpace(v) != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(strings.TrimSpace(v))); err != nil {
			return Config{}, fmt.Errorf("config: invalid LOG_LEVEL %q: %w", v, err)
		}
	}

	return cfg, nil
}
