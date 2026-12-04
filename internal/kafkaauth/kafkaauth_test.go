package kafkaauth

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadConfig(t *testing.T) {
	t.Setenv("KAFKA_SASL_USERNAME", " persist ")
	t.Setenv("KAFKA_SASL_PASSWORD", "SECRETPW")
	t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Username != "persist" || string(cfg.Password) != "SECRETPW" || cfg.CAFile != "/etc/kafka/tls/ca.pem" {
		t.Errorf("unexpected config: %+v", cfg)
	}
	if s := fmt.Sprintf("%v %+v %#v", cfg, cfg, cfg); strings.Contains(s, "SECRETPW") {
		t.Errorf("formatting the config prints the password: %s", s)
	}
}

func TestLoadConfigPasswordFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "password")
	if err := os.WriteFile(file, []byte("SECRETPW\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("KAFKA_SASL_USERNAME", "persist")
	t.Setenv("KAFKA_SASL_PASSWORD", "")
	t.Setenv("KAFKA_SASL_PASSWORD_FILE", file)
	t.Setenv("KAFKA_TLS_CA_FILE", "/etc/kafka/tls/ca.pem")
	cfg, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if string(cfg.Password) != "SECRETPW" {
		t.Errorf("Password = %q, want the file's contents without the newline", cfg.Password)
	}
}

func TestLoadConfigErrors(t *testing.T) {
	dir := t.TempDir()
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte("\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ok := map[string]string{
		"KAFKA_SASL_USERNAME": "persist", "KAFKA_SASL_PASSWORD": "pw", "KAFKA_SASL_PASSWORD_FILE": "",
		"KAFKA_TLS_CA_FILE": "/etc/kafka/tls/ca.pem",
	}
	for name, env := range map[string]map[string]string{
		"no username":            {"KAFKA_SASL_USERNAME": ""},
		"no password":            {"KAFKA_SASL_PASSWORD": ""},
		"no CA file":             {"KAFKA_TLS_CA_FILE": " "},
		"password and file":      {"KAFKA_SASL_PASSWORD_FILE": empty},
		"missing password file":  {"KAFKA_SASL_PASSWORD": "", "KAFKA_SASL_PASSWORD_FILE": filepath.Join(dir, "missing")},
		"password file is empty": {"KAFKA_SASL_PASSWORD": "", "KAFKA_SASL_PASSWORD_FILE": empty},
	} {
		t.Run(name, func(t *testing.T) {
			for k, v := range ok {
				t.Setenv(k, v)
			}
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, err := LoadConfig(); err == nil {
				t.Error("LoadConfig() error = nil, want error")
			}
		})
	}
}

func TestOpts(t *testing.T) {
	cfg := Config{Username: "persist", Password: []byte("pw")}
	if _, err := cfg.Opts(); err == nil {
		t.Error("Opts() without a CA file: error = nil, want error")
	}

	dir := t.TempDir()
	cfg.CAFile = filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(cfg.CAFile, selfSignedPEM(t), 0o600); err != nil {
		t.Fatal(err)
	}
	if opts, err := cfg.Opts(); err != nil || len(opts) != 2 {
		t.Errorf("Opts() with a CA file = %d options, %v; want 2, nil", len(opts), err)
	}

	for name, content := range map[string][]byte{"not PEM": []byte("not a certificate"), "empty": nil} {
		t.Run(name, func(t *testing.T) {
			cfg.CAFile = filepath.Join(dir, strings.ReplaceAll(name, " ", "-"))
			if err := os.WriteFile(cfg.CAFile, content, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := cfg.Opts(); err == nil {
				t.Error("Opts() error = nil, want error")
			}
		})
	}

	cfg.CAFile = filepath.Join(dir, "missing.pem")
	if _, err := cfg.Opts(); err == nil {
		t.Error("Opts() with a missing CA file: error = nil, want error")
	}
}

func selfSignedPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}
