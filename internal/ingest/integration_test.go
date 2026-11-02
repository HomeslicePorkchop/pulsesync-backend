package ingest

import (
	"bufio"
	"bytes"
	"context"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// The integration tests run against the stack from `make up`: requests go
// through Kong to the ingest container, with Kafka and Postgres and the
// simulated devices registered. Run them with `make test-integration`; they're
// skipped otherwise.
type stack struct {
	url, metricsURL string
	brokers         []string
	// env holds infra/.env, which has the fleet's API key. It's read from the
	// file so the key never appears on a command line or in CI logs.
	env map[string]string
}

// setting returns a setting the way compose resolves it: from the
// environment if set there, otherwise from infra/.env.
func (s stack) setting(key string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return s.env[key]
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	s := stack{
		url:        os.Getenv("INGEST_TEST_URL"),
		metricsURL: os.Getenv("INGEST_TEST_METRICS_URL"),
		brokers:    strings.Split(os.Getenv("KAFKA_TEST_BROKERS"), ","),
	}
	envFile := os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{
		"INGEST_TEST_URL": s.url, "INGEST_TEST_METRICS_URL": s.metricsURL,
		"KAFKA_TEST_BROKERS": s.brokers[0], "INGEST_TEST_ENV_FILE": envFile,
	} {
		if v == "" {
			t.Skipf("%s isn't set: these tests need the stack from `make up`; run `make test-integration`", name)
		}
	}
	s.env = readEnvFile(t, envFile)
	if s.setting("SIM_FLEET_API_KEY") == "" {
		t.Fatalf("%s has no SIM_FLEET_API_KEY; run `make up`", envFile)
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		resp, err := http.Get(s.metricsURL + "/healthz") //nolint:gosec,noctx // test URL from the environment
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return s
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("ingest isn't healthy at %s: %v", s.metricsURL, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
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

// post sends a frame with the fleet's API key.
func (s stack) post(t *testing.T, contentType string, body []byte) (int, string) {
	t.Helper()
	code, reply, _ := s.postWithKey(t, s.setting("SIM_FLEET_API_KEY"), contentType, body)
	return code, reply
}

// postWithKey sends a frame with the given API key, or none if key is empty.
func (s stack) postWithKey(t *testing.T, key, contentType string, body []byte) (int, string, http.Header) {
	t.Helper()
	return s.postTo(t, "/v1/telemetry", key, contentType, body)
}

// postTo sends body to path (which may include a query string), with the
// given API key in the header, or none if key is empty.
func (s stack) postTo(t *testing.T, path, key, contentType string, body []byte) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.url+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", contentType)
	if key != "" {
		req.Header.Set("apikey", key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var reply bytes.Buffer
	_, _ = reply.ReadFrom(resp.Body)
	return resp.StatusCode, strings.TrimSpace(reply.String()), resp.Header
}

// metric returns the value of one sample line from /metrics, or 0 if absent.
func (s stack) metric(t *testing.T, sample string) float64 {
	t.Helper()
	resp, err := http.Get(s.metricsURL + "/metrics") //nolint:gosec,noctx // test URL from the environment
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), sample+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
	}
	return 0
}

// liveFrame is a valid frame for a simulated device, stamped now, with a
// random seq so the test can find it on the topic.
func liveFrame() *pulsesyncv1.TelemetryFrame {
	f := validFrame()
	f.Seq = rand.Uint32() //nolint:gosec // not security-sensitive
	f.SentAt = timestamppb.Now()
	return f
}

func TestIntegrationFramesReachKafka(t *testing.T) {
	s := integrationStack(t)
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(s.brokers...),
		kgo.ConsumeTopics(Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	// Poll once so the consumer usually has its starting offsets before we
	// produce; the loop below covers the case where it doesn't yet.
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	cl.PollFetches(ctx)
	cancel()

	// POST a frame each second until one shows up on the topic, in case the
	// first was produced before the consumer's offsets were resolved.
	sent := map[uint32]*pulsesyncv1.TelemetryFrame{}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		f := liveFrame()
		if code, reply := s.post(t, "application/x-protobuf", marshal(t, f)); code != http.StatusAccepted {
			t.Fatalf("POST valid frame: %d %q, want 202", code, reply)
		}
		sent[f.GetSeq()] = f

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		fetches := cl.PollFetches(ctx)
		cancel()
		for _, r := range fetches.Records() {
			var got pulsesyncv1.TelemetryFrame
			if err := proto.Unmarshal(r.Value, &got); err != nil {
				t.Fatalf("record on %s isn't a TelemetryFrame: %v", Topic, err)
			}
			want, ours := sent[got.GetSeq()]
			if !ours || got.GetDeviceId() != want.GetDeviceId() {
				continue // another producer's frame
			}
			if string(r.Key) != want.GetDeviceId() {
				t.Errorf("record key = %q, want the device ID %q", r.Key, want.GetDeviceId())
			}
			if age := time.Since(got.GetIngestedAt().AsTime()); got.IngestedAt == nil || age < 0 || age > time.Minute {
				t.Errorf("ingested_at = %v, want ingest's clock", got.GetIngestedAt())
			}
			got.IngestedAt = nil
			if !proto.Equal(&got, want) {
				t.Errorf("frame on the topic differs from the one sent:\n got %v\nwant %v", &got, want)
			}
			return
		}
	}
	t.Fatalf("none of the %d accepted frames appeared on %s", len(sent), Topic)
}

func TestIntegrationInvalidFramesAreRejectedAndCounted(t *testing.T) {
	s := integrationStack(t)
	tests := []struct {
		reason string
		code   int
		modify func(f *pulsesyncv1.TelemetryFrame)
	}{
		// Both 403 reasons reply "forbidden"; the metric keeps the reason.
		{reasonSpO2, http.StatusBadRequest, func(f *pulsesyncv1.TelemetryFrame) { f.Spo2Percent = proto.Float64(150) }},
		{reasonSentAtSkew, http.StatusBadRequest, func(f *pulsesyncv1.TelemetryFrame) {
			f.SentAt = timestamppb.New(time.Now().Add(-time.Hour))
		}},
		{reasonUnknownDevice, http.StatusForbidden, func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = "not-a-registered-device" }},
		{reasonPatientMismatch, http.StatusForbidden, func(f *pulsesyncv1.TelemetryFrame) { f.PatientId = "sim-pat-00002" }},
	}
	for _, tt := range tests {
		t.Run(tt.reason, func(t *testing.T) {
			sample := `ingest_frames_rejected_total{reason="` + tt.reason + `"}`
			before := s.metric(t, sample)
			f := liveFrame()
			tt.modify(f)
			want := tt.reason
			if tt.code == http.StatusForbidden {
				want = "forbidden"
			}
			if code, reply := s.post(t, "application/x-protobuf", marshal(t, f)); code != tt.code || reply != want {
				t.Fatalf("got %d %q, want %d %q", code, reply, tt.code, want)
			}
			if after := s.metric(t, sample); after != before+1 {
				t.Errorf("%s went from %v to %v, want +1", sample, before, after)
			}
		})
	}
}

func TestIntegrationKongRequiresTheFleetKey(t *testing.T) {
	s := integrationStack(t)
	before := s.metric(t, "ingest_frames_accepted_total")
	for name, key := range map[string]string{"no key": "", "wrong key": strings.Repeat("x", 32)} {
		t.Run(name, func(t *testing.T) {
			if code, reply, _ := s.postWithKey(t, key, "application/x-protobuf", marshal(t, liveFrame())); code != http.StatusUnauthorized {
				t.Errorf("got %d %q, want 401 from Kong", code, reply)
			}
		})
	}
	// A key in the URL must be ignored, because Kong's access log records the
	// URL. A made-up key is used, so no real one is ever logged: Kong replies
	// "No API key found" only if it didn't read the query parameter at all
	// (a key it read but didn't recognise gets "Unauthorized").
	t.Run("key in the query string", func(t *testing.T) {
		code, reply, _ := s.postTo(t, "/v1/telemetry?apikey="+strings.Repeat("q", 32), "", "application/x-protobuf", marshal(t, liveFrame()))
		if code != http.StatusUnauthorized || !strings.Contains(reply, "No API key found") {
			t.Errorf("got %d %q, want 401 with the query parameter ignored", code, reply)
		}
	})
	if after := s.metric(t, "ingest_frames_accepted_total"); after != before {
		t.Errorf("frames without a valid key reached ingest: accepted went from %v to %v", before, after)
	}
}

// TestIntegrationKongCountsTheFleetRateLimit checks that the fleet's limit is
// configured and counted. Exceeding it (429 with Retry-After) was checked by
// hand with a low limit; reaching 20,000 requests per second here isn't
// practical.
func TestIntegrationKongCountsTheFleetRateLimit(t *testing.T) {
	s := integrationStack(t)
	want := s.setting("SIM_FLEET_RATE_LIMIT")
	if want == "" {
		want = "20000" // the compose default
	}
	code, reply, h := s.postWithKey(t, s.setting("SIM_FLEET_API_KEY"), "application/x-protobuf", marshal(t, liveFrame()))
	if code != http.StatusAccepted {
		t.Fatalf("got %d %q, want 202", code, reply)
	}
	if got := h.Get("X-RateLimit-Limit-Second"); got != want {
		t.Errorf("X-RateLimit-Limit-Second = %q, want the fleet's limit %s", got, want)
	}
	limit, _ := strconv.Atoi(want)
	if remaining, err := strconv.Atoi(h.Get("X-RateLimit-Remaining-Second")); err != nil || remaining >= limit {
		t.Errorf("X-RateLimit-Remaining-Second = %q, want a count below the limit %d", h.Get("X-RateLimit-Remaining-Second"), limit)
	}
}

func TestIntegrationKongRejectsLargeBodies(t *testing.T) {
	s := integrationStack(t)
	sample := `ingest_frames_rejected_total{reason="too_large"}`
	before := s.metric(t, sample)
	body := make([]byte, 16<<10)
	if code, reply, _ := s.postWithKey(t, s.setting("SIM_FLEET_API_KEY"), "application/x-protobuf", body); code != http.StatusRequestEntityTooLarge {
		t.Fatalf("got %d %q, want 413", code, reply)
	}
	if after := s.metric(t, sample); after != before {
		t.Errorf("the body reached ingest (%s went from %v to %v); Kong should reject it first", sample, before, after)
	}
}
