package config

import (
	"log/slog"
	"os"
	"strings"
	"testing"
)

func TestLoadUnset(t *testing.T) {
	// t.Setenv first so the original value is restored after the test.
	t.Setenv("LOG_LEVEL", "")
	if err := os.Unsetenv("LOG_LEVEL"); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load("api")
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, slog.LevelInfo)
	}
}

func TestLoad(t *testing.T) {
	tests := []struct {
		name     string
		logLevel string
		want     slog.Level
		wantErr  bool
	}{
		{name: "default", logLevel: "", want: slog.LevelInfo},
		{name: "debug", logLevel: "debug", want: slog.LevelDebug},
		{name: "case insensitive", logLevel: "WARN", want: slog.LevelWarn},
		{name: "surrounding whitespace", logLevel: " error ", want: slog.LevelError},
		{name: "invalid", logLevel: "loud", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("LOG_LEVEL", tt.logLevel)

			cfg, err := Load("ingest")
			if tt.wantErr {
				if err == nil {
					t.Fatalf("Load() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Service != "ingest" {
				t.Errorf("Service = %q, want %q", cfg.Service, "ingest")
			}
			if cfg.LogLevel != tt.want {
				t.Errorf("LogLevel = %v, want %v", cfg.LogLevel, tt.want)
			}
		})
	}
}

func TestLoadLogHashKey(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		want    string
		wantErr bool
	}{
		{name: "unset means random key", key: "", want: ""},
		{name: "valid", key: "0123456789abcdef0123456789abcdef", want: "0123456789abcdef0123456789abcdef"},
		{name: "too short", key: "short", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("LOG_LEVEL", "")
			t.Setenv("LOG_HASH_KEY", tt.key)

			cfg, err := Load("ingest")
			if tt.wantErr {
				if err == nil {
					t.Fatal("Load() error = nil, want error")
				}
				if strings.Contains(err.Error(), tt.key) {
					t.Errorf("error %q contains the key", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if string(cfg.LogHashKey) != tt.want {
				t.Errorf("LogHashKey = %q, want %q", cfg.LogHashKey, tt.want)
			}
		})
	}
}
