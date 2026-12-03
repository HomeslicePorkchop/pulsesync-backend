// Package kafkaauthtest connects the integration tests to the Kafka of the
// stack from `make up`, which requires SASL over TLS (#79).
package kafkaauthtest

import (
	"os"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth"
)

// Opts returns the client options that connect as user, whose password is
// the setting passwordKey (e.g. KAFKA_ADMIN_PASSWORD) from the environment or,
// if unset there, from env (the parsed infra/.env). The broker's CA is read
// from KAFKA_TEST_CA_FILE, which `make test-integration` sets.
func Opts(t testing.TB, env map[string]string, user, passwordKey string) []kgo.Opt {
	t.Helper()
	caFile := os.Getenv("KAFKA_TEST_CA_FILE")
	if caFile == "" {
		t.Fatal("KAFKA_TEST_CA_FILE isn't set; run `make test-integration`")
	}
	password, ok := os.LookupEnv(passwordKey)
	if !ok {
		password = env[passwordKey]
	}
	if password == "" {
		t.Fatalf("%s isn't set; run `make up`", passwordKey)
	}
	opts, err := kafkaauth.Config{Username: user, Password: []byte(password), CAFile: caFile}.Opts()
	if err != nil {
		t.Fatal(err)
	}
	return opts
}

// Admin returns the client options that connect as the super user admin, for
// tests that create topics or read and write as any service would.
func Admin(t testing.TB, env map[string]string) []kgo.Opt {
	t.Helper()
	return Opts(t, env, "admin", "KAFKA_ADMIN_PASSWORD")
}
