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
// the setting passwordKey (e.g. KAFKA_TESTS_PASSWORD) from the environment or,
// if unset there, from env (the parsed infra/.env). The broker's CA is read
// from KAFKA_TEST_CA_FILE, which `make test-integration` sets.
func Opts(t testing.TB, env map[string]string, user, passwordKey string) []kgo.Opt {
	t.Helper()
	caFile := os.Getenv("KAFKA_TEST_CA_FILE")
	if caFile == "" {
		t.Fatal("KAFKA_TEST_CA_FILE isn't set; run `make test-integration`")
	}
	opts, err := kafkaauth.Config{Username: user, Password: []byte(Password(t, env, passwordKey)), CAFile: caFile}.Opts()
	if err != nil {
		t.Fatal(err)
	}
	return opts
}

// Password returns the setting key from the environment or, if unset there,
// from env (the parsed infra/.env).
func Password(t testing.TB, env map[string]string, key string) string {
	t.Helper()
	password, ok := os.LookupEnv(key)
	if !ok {
		password = env[key]
	}
	if password == "" {
		t.Fatalf("%s isn't set; run `make up`", key)
	}
	return password
}

// Tests returns the client options that connect as the integration tests'
// user, integration-tests (#103). It may read and write the services' topics
// as any service would, create and delete it-* topics and consumer groups,
// and describe the workers' and the alert service's groups
// (infra/kafka/init.sh), but isn't a super user.
func Tests(t testing.TB, env map[string]string) []kgo.Opt {
	t.Helper()
	return Opts(t, env, "integration-tests", "KAFKA_TESTS_PASSWORD")
}
