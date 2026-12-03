package kafkaauth_test

import (
	"context"
	"crypto/tls"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
)

// The integration tests check, against the stack from `make up`, that Kafka
// turns away clients without valid credentials and that each service's user
// can only do what infra/kafka/init.sh allows (#79). Run them with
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
	return stack{brokers: strings.Split(brokers, ","), env: readEnvFile(t, envFile)}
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
// KAFKA_<SERVICE>_PASSWORD in infra/.env.
func (s stack) as(t *testing.T, user string) []kgo.Opt {
	t.Helper()
	service := strings.TrimPrefix(user, "kafka-")
	return kafkaauthtest.Opts(t, s.env, user, "KAFKA_"+strings.ToUpper(service)+"_PASSWORD")
}

func TestIntegrationRejectsClientsWithoutCredentials(t *testing.T) {
	s := integrationStack(t)
	admin := kafkaauthtest.Admin(t, s.env)
	// First check the right credentials work, so the failures below can't
	// come from an unreachable broker.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if err := s.client(t, admin...).Ping(ctx); err != nil {
		t.Fatalf("Ping() as admin: %v", err)
	}

	// admin[0] is the TLS option and admin[1] the SASL one (kafkaauth.Opts).
	sasl := func(user, password string) kgo.Opt {
		return kafkaauthtest.Opts(t, map[string]string{"P": password}, user, "P")[1]
	}
	for name, opts := range map[string][]kgo.Opt{
		"plaintext":        nil,
		"TLS without SASL": admin[:1],
		"SASL without TLS": admin[1:],
		"wrong password":   {admin[0], sasl("admin", "wrong")},
		"unknown user":     {admin[0], sasl("nobody", "x")},
		// The client doesn't trust the stack's CA, so it rejects the broker.
		"untrusted broker": {kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}), admin[1]},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			if err := s.client(t, opts...).Ping(ctx); err == nil {
				t.Error("Ping() error = nil, want the broker to refuse the client")
			}
		})
	}
	for _, user := range []string{"admin", "nobody"} {
		t.Run("SASL error for "+user, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			err := s.client(t, admin[0], sasl(user, "wrong")).Ping(ctx)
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
		{"workers", "telemetry", true},
		{"api", "telemetry", true},
		{"alerts", "alerts", true},
		{"api", "alerts", true},
		{"api", "alert-clears", true},
		{"api", "device-status", true},
		{"kafka-ui", "telemetry", true},
		{"ingest", "telemetry", false},
		{"alerts", "telemetry", false},
		{"persist", "alerts", false},
		{"workers", "alerts", false},
		{"ingest", "device-status", false},
		{"persist", "__consumer_offsets", false},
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
		{"api", "api", "telemetry"},
		{"api", "alerts", "alerts"},
		{"kafka-ui", "persist", "telemetry"},
		{"ingest", "ingest", "telemetry"},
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

// readEnvFile parses KEY=value lines, ignoring comments and blank lines.
func readEnvFile(t *testing.T, path string) map[string]string {
	t.Helper()
	b, err := os.ReadFile(path) //nolint:gosec // path from the environment
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		if k, v, ok := strings.Cut(line, "="); ok && !strings.HasPrefix(line, "#") {
			env[k] = v
		}
	}
	return env
}
