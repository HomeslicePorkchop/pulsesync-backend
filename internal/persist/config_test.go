package persist

import (
	"fmt"
	"strings"
	"testing"
)

func TestLoadConfig(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://u:SECRETPW@db/x")
	t.Setenv("KAFKA_SASL_USERNAME", "svc")
	t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
	t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
	for _, k := range []string{"PERSIST_METRICS_ADDR", "KAFKA_BROKERS", "PERSIST_GROUP", "PERSIST_ALERTS_GROUP", "PERSIST_BATCH_SIZE", "PERSIST_MAX_SKEW", "PERSIST_UNHEALTHY_AFTER"} {
		t.Setenv(k, "")
	}
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.MetricsAddr != ":9102" || fmt.Sprint(cfg.KafkaBrokers) != "[kafka-1:9092 kafka-2:9092 kafka-3:9092]" || cfg.Group != "persist" || cfg.AlertsGroup != "persist-alerts" || cfg.BatchSize != 1000 || cfg.MaxSkew.String() != "5m0s" || cfg.UnhealthyAfter.String() != "2m0s" {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
	if s := fmt.Sprintf("%v %+v", cfg, cfg); strings.Contains(s, "SECRETPW") {
		t.Errorf("formatting the config prints the database password: %s", s)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"no database":      {"DATABASE_URL": ""},
		"batch not number": {"PERSIST_BATCH_SIZE": "lots"},
		"batch zero":       {"PERSIST_BATCH_SIZE": "0"},
		"batch too large":  {"PERSIST_BATCH_SIZE": "10001"},
		"bad skew":         {"PERSIST_MAX_SKEW": "5"},
		"skew too large":   {"PERSIST_MAX_SKEW": "87600h"},
		"unhealthy short":  {"PERSIST_UNHEALTHY_AFTER": "1s"},
		"unhealthy long":   {"PERSIST_UNHEALTHY_AFTER": "2h"},
		"same groups":      {"PERSIST_ALERTS_GROUP": "persist"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://db/x")
			t.Setenv("KAFKA_SASL_USERNAME", "svc")
			t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
			t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
			t.Setenv("PERSIST_BATCH_SIZE", "")
			t.Setenv("PERSIST_MAX_SKEW", "")
			t.Setenv("PERSIST_UNHEALTHY_AFTER", "")
			t.Setenv("PERSIST_GROUP", "")
			t.Setenv("PERSIST_ALERTS_GROUP", "")
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := LoadConfig(); err == nil {
				t.Error("LoadConfig() error = nil, want error")
			}
		})
	}
}
