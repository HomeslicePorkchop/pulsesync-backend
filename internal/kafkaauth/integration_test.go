package kafkaauth_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/stacktest"
)

// The integration tests check, against the stack from `make up`, that Kafka
// turns away clients without valid credentials and that each service's user
// can only do what infra/kafka/init.sh allows (#79, #103). Run them with
// `make test-integration`; they're skipped otherwise. Nothing they try to
// produce is allowed, so they never write to the stack's topics.

type stack struct {
	brokers []string
	env     map[string]string
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	brokers, envFile := os.Getenv("KAFKA_TEST_BROKERS"), os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{"KAFKA_TEST_BROKERS": brokers, "INGEST_TEST_ENV_FILE": envFile} {
		if v == "" {
			t.Skipf("%s isn't set: these tests need the stack from `make up`; run `make test-integration`", name)
		}
	}
	return stack{brokers: strings.Split(brokers, ","), env: stacktest.ReadEnvFile(t, envFile)}
}

// client returns a client of the stack's brokers with opts.
func (s stack) client(t *testing.T, opts ...kgo.Opt) *kgo.Client {
	t.Helper()
	cl, err := kgo.NewClient(append(slices.Clip(opts), kgo.SeedBrokers(s.brokers...))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	return cl
}

// as returns the client options of a service's user, whose password is
// KAFKA_<SERVICE>_PASSWORD in infra/.env, or of the integration tests' user.
func (s stack) as(t *testing.T, user string) []kgo.Opt {
	t.Helper()
	if user == "integration-tests" {
		return kafkaauthtest.Tests(t, s.env)
	}
	// bench is opt-in, so there's nothing to check where it isn't set up.
	if user == "bench" {
		password, ok := os.LookupEnv("KAFKA_BENCH_PASSWORD")
		if !ok {
			password = s.env["KAFKA_BENCH_PASSWORD"]
		}
		if password == "" {
			t.Skip("KAFKA_BENCH_PASSWORD is empty, so there's no bench user")
		}
	}
	service := strings.TrimPrefix(user, "kafka-")
	return kafkaauthtest.Opts(t, s.env, user, "KAFKA_"+strings.ToUpper(service)+"_PASSWORD")
}

func TestIntegrationRejectsClientsWithoutCredentials(t *testing.T) {
	s := integrationStack(t)
	tests := kafkaauthtest.Tests(t, s.env)
	// First check the right credentials work, so the failures below can't
	// come from an unreachable broker.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := s.client(t, tests...).Ping(ctx); err != nil {
		t.Fatalf("Ping() as integration-tests: %v", err)
	}

	// tests[0] is the TLS option and tests[1] the SASL one (kafkaauth.Opts).
	sasl := func(user, password string) kgo.Opt {
		return kafkaauthtest.Opts(t, map[string]string{"P": password}, user, "P")[1]
	}
	for name, opts := range map[string][]kgo.Opt{
		"plaintext":        nil,
		"TLS without SASL": tests[:1],
		"SASL without TLS": tests[1:],
		"wrong password":   {tests[0], sasl("integration-tests", "wrong")},
		"unknown user":     {tests[0], sasl("nobody", "x")},
		// The client doesn't trust the stack's CA, so it rejects the broker.
		"untrusted broker": {kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}), tests[1]},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := s.client(t, opts...).Ping(ctx); err == nil {
				t.Error("Ping() error = nil, want the broker to refuse the client")
			}
		})
	}
	for _, user := range []string{"integration-tests", "nobody"} {
		t.Run("SASL error for "+user, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			err := s.client(t, tests[0], sasl(user, "wrong")).Ping(ctx)
			if !errors.Is(err, kerr.SaslAuthenticationFailed) {
				t.Errorf("Ping() error = %v, want %v", err, kerr.SaslAuthenticationFailed)
			}
		})
	}
}

func TestIntegrationServicesCantProduceOutsideTheirACLs(t *testing.T) {
	s := integrationStack(t)
	for _, c := range []struct{ user, topic string }{
		// Only ingest may write telemetry.
		{"persist", "telemetry"},
		{"workers", "telemetry"},
		{"alerts", "telemetry"},
		{"api", "telemetry"},
		{"kafka-ui", "telemetry"},
		// Only the workers may write alerts, clears and device status.
		{"ingest", "alerts"},
		{"persist", "alerts"},
		{"alerts", "alerts"},
		{"api", "alerts"},
		{"api", "alert-clears"},
		{"bench", "alerts"},
		{"ingest", "device-status"},
	} {
		t.Run(c.user+" to "+c.topic, func(t *testing.T) {
			t.Parallel()
			// Without idempotence, the producer doesn't first need a
			// producer ID, so the topic's ACL is what's checked.
			cl := s.client(t, append(s.as(t, c.user), kgo.DisableIdempotentWrite(), kgo.RecordRetries(1))...)
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			err := cl.ProduceSync(ctx, &kgo.Record{Topic: c.topic, Value: []byte("forged")}).FirstErr()
			if !errors.Is(err, kerr.TopicAuthorizationFailed) {
				t.Errorf("produce error = %v, want %v", err, kerr.TopicAuthorizationFailed)
			}
		})
	}
}

func TestIntegrationServicesConsumeOnlyTheirTopics(t *testing.T) {
	s := integrationStack(t)
	for _, c := range []struct {
		user, topic string
		allowed     bool
	}{
		{"persist", "telemetry", true},
		// The alert history (#39).
		{"persist", "alerts", true},
		{"workers", "telemetry", true},
		{"api", "telemetry", true},
		{"alerts", "alerts", true},
		{"api", "alerts", true},
		{"api", "alert-clears", true},
		{"api", "device-status", true},
		{"kafka-ui", "telemetry", true},
		// The benchmarks' alert recorder reads alerts only.
		{"bench", "alerts", true},
		{"bench", "telemetry", false},
		{"bench", "alert-clears", false},
		{"bench", "device-status", false},
		{"ingest", "telemetry", false},
		{"alerts", "telemetry", false},
		{"persist", "alert-clears", false},
		{"workers", "alerts", false},
		{"ingest", "device-status", false},
		{"persist", "__consumer_offsets", false},
		// Named topics only (#103).
		{"kafka-ui", "__consumer_offsets", false},
		{"integration-tests", "__consumer_offsets", false},
	} {
		t.Run(c.user+" from "+c.topic, func(t *testing.T) {
			t.Parallel()
			cl := s.client(t, append(s.as(t, c.user),
				kgo.ConsumeTopics(c.topic),
				kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
				kgo.FetchMaxWait(500*time.Millisecond),
			)...)
			// A client that can't log in reports no fetch errors, only
			// retries, so check it can before taking silence as allowed.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := cl.Ping(ctx); err != nil {
				t.Fatalf("Ping() as %s: %v", c.user, err)
			}
			err := firstFetchError(t, cl, 5*time.Second)
			switch {
			case c.allowed && err != nil:
				t.Errorf("fetch error = %v, want none", err)
			case !c.allowed && !errors.Is(err, kerr.TopicAuthorizationFailed):
				t.Errorf("fetch error = %v, want %v", err, kerr.TopicAuthorizationFailed)
			}
		})
	}
}

func TestIntegrationServicesJoinOnlyTheirGroup(t *testing.T) {
	s := integrationStack(t)
	for _, c := range []struct{ user, group, topic string }{
		{"persist", "workers", "telemetry"},
		{"workers", "persist", "telemetry"},
		{"alerts", "persist-alerts", "alerts"},
		{"api", "api", "telemetry"},
		{"api", "alerts", "alerts"},
		{"kafka-ui", "persist", "telemetry"},
		{"ingest", "ingest", "telemetry"},
		// bench reads without a group.
		{"bench", "bench", "alerts"},
		{"bench", "alerts", "alerts"},
	} {
		t.Run(c.user+" in "+c.group, func(t *testing.T) {
			t.Parallel()
			cl := s.client(t, append(s.as(t, c.user),
				kgo.ConsumerGroup(c.group),
				kgo.ConsumeTopics(c.topic),
				kgo.DisableAutoCommit(),
			)...)
			err := firstFetchError(t, cl, 15*time.Second)
			if !errors.Is(err, kerr.GroupAuthorizationFailed) {
				t.Errorf("fetch error = %v, want %v", err, kerr.GroupAuthorizationFailed)
			}
		})
	}
}

// TestIntegrationKafkaUISeesOnlyTheServicesTopics checks that the Kafka UI's
// user can't read a topic created after its ACLs were set (#103).
func TestIntegrationKafkaUISeesOnlyTheServicesTopics(t *testing.T) {
	s := integrationStack(t)
	adm := kadm.NewClient(s.client(t, kafkaauthtest.Tests(t, s.env)...))
	topic := fmt.Sprintf("it-kafkaauth-%08x", rand.Uint32()) //nolint:gosec // a test topic name
	if _, err := adm.CreateTopic(t.Context(), 1, -1, nil, topic); err != nil {
		t.Fatalf("create topic %s: %v", topic, err)
	}
	t.Cleanup(func() { _, _ = adm.DeleteTopics(context.Background(), topic) })

	cl := s.client(t, append(s.as(t, "kafka-ui"),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.FetchMaxWait(500*time.Millisecond),
	)...)
	if err := firstFetchError(t, cl, 10*time.Second); !errors.Is(err, kerr.TopicAuthorizationFailed) {
		t.Errorf("fetch error = %v, want %v", err, kerr.TopicAuthorizationFailed)
	}
}

// TestIntegrationTestsUserIsLimited checks the integration tests' user can't
// do more than its ACLs allow (#103): it may create it-* topics, but no
// other.
func TestIntegrationTestsUserIsLimited(t *testing.T) {
	s := integrationStack(t)
	adm := kadm.NewClient(s.client(t, kafkaauthtest.Tests(t, s.env)...))
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	topic := fmt.Sprintf("kafkaauth-%08x", rand.Uint32()) //nolint:gosec // a test topic name
	resp, err := adm.CreateTopic(ctx, 1, -1, nil, topic)
	if err == nil {
		err = resp.Err
	}
	switch {
	case err == nil:
		// This user can't delete it either.
		t.Errorf("created topic %s, want %v; delete it as admin with kafka-topics.sh --delete", topic, kerr.TopicAuthorizationFailed)
	case !errors.Is(err, kerr.TopicAuthorizationFailed):
		t.Errorf("create topic error = %v, want %v", err, kerr.TopicAuthorizationFailed)
	}
}

// TestIntegrationAdminCantLogInOnClientListeners checks the super user admin
// has no SCRAM password, so it can't log in on INTERNAL or EXTERNAL even
// with its real password; only on BROKER, with PLAIN (#103). It runs Kafka's
// own client in kafka-1's container, which reaches INTERNAL (kafka-1:9092)
// and EXTERNAL (its port 9094, advertised as localhost:KAFKA_1_HOST_PORT) and
// holds admin's password, so the test doesn't need it. The integration tests' user, logging in the same way,
// shows the check itself works.
func TestIntegrationAdminCantLogInOnClientListeners(t *testing.T) {
	s := integrationStack(t)
	// The client goes on to the address EXTERNAL advertises, which is
	// reachable in the container only if it's the port it listens on.
	// Compose prefers the shell's KAFKA_1_HOST_PORT to infra/.env's. The
	// other nodes' EXTERNAL addresses (localhost:9096 and 9097 by default)
	// lead nowhere from kafka-1's container; Kafka's client reports them but
	// still succeeds once it has logged in to the one it bootstraps from, and
	// an authentication failure there fails it (#137).
	if port := stacktest.HostPort(s.env, "KAFKA_1_HOST_PORT", "9094"); port != "9094" {
		t.Skipf("KAFKA_1_HOST_PORT is %s: EXTERNAL advertises a port the broker's container doesn't listen on", port)
	}
	// Not a skip: this is the only check of admin's access, and the stack
	// it runs against is already up.
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker isn't on PATH: this test runs Kafka's client inside the broker's container")
	}
	// INGEST_TEST_ENV_FILE is infra/.env, next to the compose file.
	composeFile := filepath.Join(filepath.Dir(os.Getenv("INGEST_TEST_ENV_FILE")), "docker-compose.yml")
	// login connects as user (with admin's password when password is
	// empty) to addr from inside the broker's container, and returns the
	// client's output and whether it could log in. The password is passed
	// on stdin, never on a command line.
	login := func(t *testing.T, user, password, addr string) (string, bool) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, docker, "compose", "-f", composeFile, "exec", "-T", "kafka-1", "sh", "-c", loginScript) //nolint:gosec // fixed command
		cmd.Stdin = strings.NewReader(user + "\n" + password + "\n" + addr + "\n")
		out, err := cmd.CombinedOutput()
		var exit *exec.ExitError
		if err != nil && !errors.As(err, &exit) {
			t.Fatalf("docker compose exec: %v; output:\n%s", err, out)
		}
		return string(out), err == nil
	}
	testsPassword := kafkaauthtest.Password(t, s.env, "KAFKA_TESTS_PASSWORD")
	for _, listener := range []struct{ name, addr string }{{"INTERNAL", "kafka-1:9092"}, {"EXTERNAL", "localhost:9094"}} {
		// One at a time: each runs a JVM in kafka-1's container, which on CI's
		// small runner slowed the logins past Kafka's client timeout (#137).
		t.Run(listener.name, func(t *testing.T) {
			if out, ok := login(t, "integration-tests", testsPassword, listener.addr); !ok {
				t.Fatalf("integration-tests can't log in on %s, so the check doesn't work; output:\n%s", listener.addr, out)
			}
			out, ok := login(t, "admin", "", listener.addr)
			if ok {
				t.Errorf("admin logged in on %s, want it refused", listener.addr)
			} else if !strings.Contains(out, "SaslAuthenticationException") {
				t.Errorf("admin on %s failed, but not to log in; output:\n%s", listener.addr, out)
			}
		})
	}
}

// loginScript reads a user, a password (admin's if empty, from the broker's
// environment or PULSESYNC_ADMIN_PASSWORD_FILE) and a broker address from
// stdin, and exits 0 if Kafka's client can log in there with SCRAM-SHA-512
// over TLS. Passwords are letters and digits only (.env.example). Without
// admin's real password the check would pass whatever admin's access, so
// the script fails differently then.
const loginScript = `set -eu
read -r user; read -r password; read -r addr
if [ -z "$password" ]; then
	password=${PULSESYNC_ADMIN_PASSWORD:-}
	[ -n "$password" ] || [ -z "${PULSESYNC_ADMIN_PASSWORD_FILE:-}" ] || password=$(cat "$PULSESYNC_ADMIN_PASSWORD_FILE")
	[ -n "$password" ] || { echo "no admin password in the broker's container" >&2; exit 3; }
fi
umask 077
f=$(mktemp)
trap 'rm -f "$f"' EXIT
# A slow runner can take longer than the tool's defaults (5 s per request,
# 10 s to connect) to log in.
printf '%s\n' security.protocol=SASL_SSL sasl.mechanism=SCRAM-SHA-512 ssl.truststore.type=PEM \
	request.timeout.ms=30000 socket.connection.setup.timeout.ms=30000 socket.connection.setup.timeout.max.ms=30000 \
	ssl.truststore.location=/etc/kafka/tls/ca.pem \
	"sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"$user\" password=\"$password\";" >"$f"
/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server "$addr" --command-config "$f" >/dev/null
`

// firstFetchError polls cl for up to wait and returns the first error it
// reports, or nil if there's none.
func firstFetchError(t *testing.T, cl *kgo.Client, wait time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), wait)
	defer cancel()
	for ctx.Err() == nil {
		for _, e := range cl.PollFetches(ctx).Errors() {
			if !errors.Is(e.Err, context.DeadlineExceeded) && !errors.Is(e.Err, context.Canceled) {
				return e.Err
			}
		}
	}
	return nil
}
