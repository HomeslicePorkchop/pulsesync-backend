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
	t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
	// Exactly the minimum length, with a marker to look for in the output.
	t.Setenv("INGEST_GATEWAY_KEY", "GATEWAYKEY"+strings.Repeat("k", minGatewayKeyLen-len("GATEWAYKEY")))
	for _, k := range []string{"INGEST_ADDR", "INGEST_METRICS_ADDR", "KAFKA_BROKERS", "INGEST_MAX_SKEW", "INGEST_REGISTRY_REFRESH", "INGEST_REGISTRY_MAX_AGE", "INGEST_DRAIN"} {
		t.Setenv(k, "")
	}
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8081" || cfg.MetricsAddr != ":9101" || fmt.Sprint(cfg.KafkaBrokers) != "[kafka-1:9092 kafka-2:9092 kafka-3:9092]" ||
		cfg.MaxSkew != 5*time.Minute || cfg.RegistryRefresh != 30*time.Second || cfg.RegistryMaxAge != 5*time.Minute ||
		cfg.Drain != 15*time.Second {
		t.Errorf("unexpected defaults: %+v", cfg)
	}
	if s := fmt.Sprintf("%v %+v", cfg, cfg); strings.Contains(s, "SECRETPW") || strings.Contains(s, "GATEWAYKEY") {
		t.Errorf("formatting the config prints the database password or the gateway key: %s", s)
	}

	t.Setenv("KAFKA_BROKERS", "a:1,b:2")
	t.Setenv("INGEST_MAX_SKEW", "1m")
	t.Setenv("INGEST_DRAIN", "0s")
	if cfg, err = LoadConfig(); err != nil || fmt.Sprint(cfg.KafkaBrokers) != "[a:1 b:2]" || cfg.MaxSkew != time.Minute || cfg.Drain != 0 {
		t.Errorf("overrides not applied: %+v, %v", cfg, err)
	}
	t.Setenv("INGEST_DRAIN", "1m")
	if cfg, err = LoadConfig(); err != nil || cfg.Drain != time.Minute {
		t.Errorf("INGEST_DRAIN=1m: %v, %v", cfg.Drain, err)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"no database":                  {"DATABASE_URL": ""},
		"no gateway key":               {"INGEST_GATEWAY_KEY": ""},
		"short gateway key":            {"INGEST_GATEWAY_KEY": strings.Repeat("k", minGatewayKeyLen-1)},
		"gateway key with a CR":        {"INGEST_GATEWAY_KEY": strings.Repeat("k", minGatewayKeyLen) + "\r"},
		"gateway key with a space":     {"INGEST_GATEWAY_KEY": strings.Repeat("k", minGatewayKeyLen) + " "},
		"gateway key with punctuation": {"INGEST_GATEWAY_KEY": strings.Repeat("k", minGatewayKeyLen) + "-"},
		"bad skew":                     {"INGEST_MAX_SKEW": "5"},
		"negative refresh":             {"INGEST_REGISTRY_REFRESH": "-1s"},
		"bad max age":                  {"INGEST_REGISTRY_MAX_AGE": "5"},
		"max age not over refresh":     {"INGEST_REGISTRY_REFRESH": "1m", "INGEST_REGISTRY_MAX_AGE": "1m"},
		"negative drain":               {"INGEST_DRAIN": "-1s"},
		"drain over a minute":          {"INGEST_DRAIN": "61s"},
		"drain without a unit":         {"INGEST_DRAIN": "12"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("DATABASE_URL", "postgres://db/x")
			t.Setenv("KAFKA_SASL_USERNAME", "svc")
			t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
			t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
			t.Setenv("INGEST_GATEWAY_KEY", strings.Repeat("k", minGatewayKeyLen))
			t.Setenv("INGEST_MAX_SKEW", "")
			t.Setenv("INGEST_REGISTRY_REFRESH", "")
			t.Setenv("INGEST_REGISTRY_MAX_AGE", "")
			t.Setenv("INGEST_DRAIN", "")
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := LoadConfig(); err == nil {
				t.Error("LoadConfig() error = nil, want error")
			}
		})
	}
}
