package redisconn_test

import (
	"crypto/tls"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn/redisconntest"
)

func setEnv(t *testing.T, kv map[string]string) {
	t.Helper()
	for _, k := range []string{"REDIS_ADDR", "REDIS_USERNAME", "REDIS_PASSWORD", "REDIS_TLS_CA_FILE", "REDIS_SENTINEL_ADDRS", "REDIS_SENTINEL_MASTER"} {
		t.Setenv(k, kv[k])
	}
}

func TestLoadConfigDefaults(t *testing.T) {
	setEnv(t, map[string]string{"REDIS_PASSWORD": "secret", "REDIS_TLS_CA_FILE": redisconntest.CAFile(t)})
	cfg, err := redisconn.LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != "redis:6379" || cfg.MasterName != redisconn.DefaultMasterName || cfg.Replicated() || cfg.Username != "" {
		t.Errorf("defaults = %+v", cfg)
	}
	if strings.Contains(fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg), "secret") {
		t.Error("the password printed")
	}
}

func TestLoadConfigSentinel(t *testing.T) {
	setEnv(t, map[string]string{
		"REDIS_USERNAME":        "pulsesync",
		"REDIS_PASSWORD":        "secret",
		"REDIS_TLS_CA_FILE":     redisconntest.CAFile(t),
		"REDIS_SENTINEL_ADDRS":  " s1:26379, s2:26379 ,s3:26379",
		"REDIS_SENTINEL_MASTER": "other",
	})
	cfg, err := redisconn.LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"s1:26379", "s2:26379", "s3:26379"}; !slices.Equal(cfg.SentinelAddrs, want) {
		t.Errorf("SentinelAddrs = %q, want %q", cfg.SentinelAddrs, want)
	}
	if cfg.MasterName != "other" || !cfg.Replicated() || cfg.Username != "pulsesync" {
		t.Errorf("config = %+v", cfg)
	}
}

// TestNewClientUsesTLS checks both kinds of client verify the servers'
// certificates against the configured CA only, with each address's own host
// as the name, and log in as the configured user.
func TestNewClientUsesTLS(t *testing.T) {
	for name, sentinels := range map[string]string{"direct": "", "sentinel": "s1:26379"} {
		t.Run(name, func(t *testing.T) {
			setEnv(t, map[string]string{"REDIS_USERNAME": "pulsesync", "REDIS_PASSWORD": "secret", "REDIS_TLS_CA_FILE": redisconntest.CAFile(t), "REDIS_SENTINEL_ADDRS": sentinels})
			cfg, err := redisconn.LoadConfig()
			if err != nil {
				t.Fatal(err)
			}
			rdb := cfg.NewClient(1)
			defer func() { _ = rdb.Close() }()
			o := rdb.Options()
			if o.TLSConfig == nil || o.TLSConfig.RootCAs == nil || o.TLSConfig.InsecureSkipVerify ||
				o.TLSConfig.ServerName != "" || o.TLSConfig.MinVersion < tls.VersionTLS12 {
				t.Errorf("TLSConfig = %+v", o.TLSConfig)
			}
			if o.Username != "pulsesync" {
				t.Errorf("Username = %q", o.Username)
			}
		})
	}
}

func TestLoadConfigRejectsBadValues(t *testing.T) {
	ca := redisconntest.CAFile(t)
	notPEM := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, env := range map[string]map[string]string{
		"no password":    {"REDIS_TLS_CA_FILE": ca},
		"no CA":          {"REDIS_PASSWORD": "x"},
		"missing CA":     {"REDIS_PASSWORD": "x", "REDIS_TLS_CA_FILE": filepath.Join(t.TempDir(), "none.pem")},
		"CA not PEM":     {"REDIS_PASSWORD": "x", "REDIS_TLS_CA_FILE": notPEM},
		"empty sentinel": {"REDIS_PASSWORD": "x", "REDIS_TLS_CA_FILE": ca, "REDIS_SENTINEL_ADDRS": "s1:26379,,s2:26379"},
		"no port":        {"REDIS_PASSWORD": "x", "REDIS_TLS_CA_FILE": ca, "REDIS_SENTINEL_ADDRS": "s1"},
		"empty port":     {"REDIS_PASSWORD": "x", "REDIS_TLS_CA_FILE": ca, "REDIS_SENTINEL_ADDRS": "s1:"},
		"no host":        {"REDIS_PASSWORD": "x", "REDIS_TLS_CA_FILE": ca, "REDIS_SENTINEL_ADDRS": ":26379"},
		"trailing comma": {"REDIS_PASSWORD": "x", "REDIS_TLS_CA_FILE": ca, "REDIS_SENTINEL_ADDRS": "s1:26379,"},
	} {
		t.Run(name, func(t *testing.T) {
			setEnv(t, env)
			if _, err := redisconn.LoadConfig(); err == nil {
				t.Errorf("%v was accepted", env)
			}
		})
	}
}
