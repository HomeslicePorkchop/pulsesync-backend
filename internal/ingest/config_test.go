package ingest

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestLoadConfig(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:SECRETPW@db/x")
	t.Setenv("KAFKA_SASL_USERNAME", "svc")
	t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
	for _, k := range []string{"INGEST_ADDR", "INGEST_METRICS_ADDR", "KAFKA_BROKERS", "INGEST_MAX_SKEW", "INGEST_REGISTRY_REFRESH"} {
		t.Setenv(k, "")
	}
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8081" || cfg.MetricsAddr != ":9101" || fmt.Sprint(cfg.KafkaBrokers) != "[kafka:9092]" ||
		cfg.MaxSkew != 5*time.Minute || cfg.RegistryRefresh != 30*time.Second {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
	if s := fmt.Sprintf("%v %+v", cfg, cfg); strings.Contains(s, "SECRETPW") {
		t.Errorf("formatting the config prints the database password: %s", s)
	}

	t.Setenv("KAFKA_BROKERS", "a:1,b:2")
	t.Setenv("INGEST_MAX_SKEW", "1m")
	if cfg, err = LoadConfig(); err != nil || fmt.Sprint(cfg.KafkaBrokers) != "[a:1 b:2]" || cfg.MaxSkew != time.Minute {
		t.Errorf("overrides not applied: %+v, %v", cfg, err)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"no database":      {"DATABASE_URL": ""},
		"bad skew":         {"INGEST_MAX_SKEW": "5"},
		"negative refresh": {"INGEST_REGISTRY_REFRESH": "-1s"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://db/x")
			t.Setenv("KAFKA_SASL_USERNAME", "svc")
			t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
			t.Setenv("INGEST_MAX_SKEW", "")
			t.Setenv("INGEST_REGISTRY_REFRESH", "")
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := LoadConfig(); err == nil {
				t.Error("LoadConfig() error = nil, want error")
			}
		})
	}
}
