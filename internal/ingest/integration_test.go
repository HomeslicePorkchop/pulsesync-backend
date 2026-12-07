package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/promtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/stacktest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/workers/workerstest"
)

// The integration tests run against the stack from `make up`: requests go
// through Kong to the ingest container, with Kafka and Postgres and the
// simulated devices registered. Run them with `make test-integration`; they're
// skipped otherwise. Ingest's metrics are read through Prometheus, which
// scrapes every instance: no metrics port is published, so ingest can be
// scaled.
type stack struct {
	url, promURL string
	brokers      []string
	// env holds infra/.env, which has the fleet's API key. It's read from the
	// file so the key never appears on a command line or in CI logs.
	env map[string]string
	// liveDevice and livePatient are the simulated device liveFrame sends as
	// and its patient: the last one registered, as simulators tend to use
	// the first ones, whose heartbeat state the tests reset when they end
	// (#106).
	liveDevice, livePatient string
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
		url:     os.Getenv("INGEST_TEST_URL"),
		promURL: os.Getenv("TEST_PROMETHEUS_URL"),
		brokers: strings.Split(os.Getenv("KAFKA_TEST_BROKERS"), ","),
	}
	envFile := os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{
		"INGEST_TEST_URL": s.url, "TEST_PROMETHEUS_URL": s.promURL,
		"KAFKA_TEST_BROKERS": s.brokers[0], "INGEST_TEST_ENV_FILE": envFile,
	} {
		if v == "" {
			t.Skipf("%s isn't set: these tests need the stack from `make up`; run `make test-integration`", name)
		}
	}
	s.env = stacktest.ReadEnvFile(t, envFile)
	if s.setting("SIM_FLEET_API_KEY") == "" {
		t.Fatalf("%s has no SIM_FLEET_API_KEY; run `make up`", envFile)
	}
	s.liveDevice, s.livePatient = lastSimDevice(t, s)
	// The running workers get the accepted frames too (#106).
	workerstest.ForgetDevices(t, s.env, s.liveDevice)
	deadline := time.Now().Add(60 * time.Second)
	for {
		// Every instance Prometheus knows of answered its last scrape.
		up, ok, err := s.query(`min(up{job="ingest"})`)
		if err == nil && ok && up == 1 {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("Prometheus at %s doesn't see ingest up (got %v, %v): %v", s.promURL, up, ok, err)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// query runs an instant PromQL query that returns at most one series, and
// returns its value; ok is false if it returned none.
func (s stack) query(q string) (v float64, ok bool, err error) {
	return promtest.Query(context.Background(), s.promURL, q)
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

// metric returns sample, a PromQL selector, summed over the ingest instances
// Prometheus scrapes, as of a scrape of each that started after the call (see
// promtest.Metric).
func (s stack) metric(t *testing.T, sample string) float64 {
	t.Helper()
	return promtest.Metric(t, s.promURL, "ingest", sample)
}

// lastSimDevice returns the simulated device `make seed-sim` registered
// last (the highest-numbered sim-dev-N), and its patient.
func lastSimDevice(t *testing.T, s stack) (device, patient string) {
	t.Helper()
	stacktest.RequirePostgresCA(t)
	// Never printed: it carries the password.
	dsn := stacktest.PostgresDSN(s.env, s.setting("POSTGRES_USER"), s.setting("POSTGRES_PASSWORD"), s.setting("POSTGRES_DB"))
	db, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	defer func() { _ = db.Close(context.Background()) }()
	// By length first: the numbers are zero-padded to 5 digits, not to the
	// same width.
	err = db.QueryRow(t.Context(), `SELECT id, patient_id FROM devices
		WHERE id LIKE 'sim-dev-%' AND patient_id IS NOT NULL
		ORDER BY length(id) DESC, id DESC LIMIT 1`).Scan(&device, &patient)
	if err != nil {
		t.Fatalf("find a simulated device: %v; run `make up`", err)
	}
	return device, patient
}

// liveFrame is a valid frame for the stack's liveDevice, stamped now, with a
// random seq so the test can find it on the topic.
func (s stack) liveFrame() *pulsesyncv1.TelemetryFrame {
	f := validFrame()
	f.DeviceId, f.PatientId = s.liveDevice, s.livePatient
	f.Seq = rand.Uint32() //nolint:gosec // not security-sensitive
	f.SentAt = timestamppb.Now()
	return f
}

func TestIntegrationFramesReachKafka(t *testing.T) {
	s := integrationStack(t)
	cl, err := kgo.NewClient(append(kafkaauthtest.Tests(t, s.env),
		kgo.SeedBrokers(s.brokers...),
		kgo.ConsumeTopics(Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)...)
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
		f := s.liveFrame()
		if code, reply := s.post(t, "application/x-protobuf", marshal(t, f)); code != http.StatusAccepted {
			t.Fatalf("POST valid frame: %d %q, want 202", code, reply)
		}
		sent[f.GetSeq()] = f

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		fetches := cl.PollFetches(ctx)
		cancel()
		for _, r := range fetches.Records() {
			// Other packages' tests, run in parallel, produce records
			// that aren't frames (persist's "not a frame").
			var got pulsesyncv1.TelemetryFrame
			if proto.Unmarshal(r.Value, &got) != nil {
				continue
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
		{reasonPatientMismatch, http.StatusForbidden, func(f *pulsesyncv1.TelemetryFrame) { f.PatientId = "it-not-" + f.GetPatientId() }},
	}
	for _, tt := range tests {
		t.Run(tt.reason, func(t *testing.T) {
			sample := `ingest_frames_rejected_total{reason="` + tt.reason + `"}`
			before := s.metric(t, sample)
			f := s.liveFrame()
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
			if code, reply, _ := s.postWithKey(t, key, "application/x-protobuf", marshal(t, s.liveFrame())); code != http.StatusUnauthorized {
				t.Errorf("got %d %q, want 401 from Kong", code, reply)
			}
		})
	}
	// A key in the URL must be ignored, because Kong's access log records the
	// URL. A made-up key is used, so no real one is ever logged: Kong replies
	// "No API key found" only if it didn't read the query parameter at all
	// (a key it read but didn't recognise gets "Unauthorized").
	t.Run("key in the query string", func(t *testing.T) {
		code, reply, _ := s.postTo(t, "/v1/telemetry?apikey="+strings.Repeat("q", 32), "", "application/x-protobuf", marshal(t, s.liveFrame()))
		if code != http.StatusUnauthorized || !strings.Contains(reply, "No API key found") {
			t.Errorf("got %d %q, want 401 with the query parameter ignored", code, reply)
		}
	})
	if after := s.metric(t, "ingest_frames_accepted_total"); after != before {
		t.Errorf("frames without a valid key reached ingest: accepted went from %v to %v", before, after)
	}
}

// TestIntegrationOnlyKongReachesIngest posts valid frames straight to ingest
// from another container on the compose network (Grafana), skipping Kong and
// its fleet key check: ingest must refuse them, with or without a made-up
// gateway key (#80). Frames sent through Kong with the fleet's key are
// accepted, even when the client sends its own gateway key header, which
// Kong replaces.
func TestIntegrationOnlyKongReachesIngest(t *testing.T) {
	s := integrationStack(t)
	// Not a skip: this is the only check that ingest can't be reached around
	// Kong, and the stack it runs against is already up.
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker isn't on PATH: this test runs a request inside the Grafana container")
	}
	// INGEST_TEST_ENV_FILE is infra/.env, next to the compose file.
	composeFile := filepath.Join(filepath.Dir(os.Getenv("INGEST_TEST_ENV_FILE")), "docker-compose.yml")
	status := regexp.MustCompile(`HTTP/1\.1 (\d{3})`)
	// direct posts a frame to ingest from inside the Grafana container with
	// BusyBox wget, and returns the HTTP status ingest replied with. Grafana
	// is on the compose network like ingest, and its image has wget (its
	// healthcheck uses it).
	direct := func(t *testing.T, headers ...string) int {
		t.Helper()
		body, err := protojson.Marshal(s.liveFrame())
		if err != nil {
			t.Fatal(err)
		}
		args := []string{"compose", "-f", composeFile, "exec", "-T", "grafana", "wget", "-S", "-O", "-", "-T", "10",
			"--header", "Content-Type: application/json"}
		for _, h := range headers {
			args = append(args, "--header", h)
		}
		args = append(args, "--post-data", string(body), "http://ingest:8081/v1/telemetry")
		// wget's -T bounds the request; this bounds a stuck docker exec.
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		// wget exits 1 on any error status, so only the reply's status line counts.
		out, runErr := exec.CommandContext(ctx, docker, args...).CombinedOutput() //nolint:gosec // fixed command, test-made arguments
		m := status.FindSubmatch(out)
		if m == nil {
			t.Fatalf("no HTTP status from ingest (docker: %v); output:\n%s", runErr, out)
		}
		code, _ := strconv.Atoi(string(m[1]))
		return code
	}

	sample := `ingest_frames_rejected_total{reason="not_from_gateway"}`
	refusedBefore := s.metric(t, sample)
	acceptedBefore := s.metric(t, "ingest_frames_accepted_total")
	for name, headers := range map[string][]string{
		"no gateway key":    nil,
		"wrong gateway key": {"X-PulseSync-Gateway-Key: " + strings.Repeat("x", 32)},
	} {
		t.Run(name, func(t *testing.T) {
			if code := direct(t, headers...); code != http.StatusForbidden {
				t.Errorf("ingest replied %d to a frame that skipped Kong, want 403", code)
			}
		})
	}
	if got := s.metric(t, sample) - refusedBefore; got != 2 {
		t.Errorf("%s went up by %v, want 2", sample, got)
	}
	if after := s.metric(t, "ingest_frames_accepted_total"); after != acceptedBefore {
		t.Errorf("frames that skipped Kong were accepted: accepted went from %v to %v", acceptedBefore, after)
	}

	t.Run("through Kong with a client-sent gateway key", func(t *testing.T) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.url+"/v1/telemetry", bytes.NewReader(marshal(t, s.liveFrame())))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/x-protobuf")
		req.Header.Set("apikey", s.setting("SIM_FLEET_API_KEY"))
		req.Header.Set("X-PulseSync-Gateway-Key", strings.Repeat("x", 32))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Errorf("got %d, want 202: Kong should replace the client's gateway key with its own", resp.StatusCode)
		}
	})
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
	code, reply, h := s.postWithKey(t, s.setting("SIM_FLEET_API_KEY"), "application/x-protobuf", marshal(t, s.liveFrame()))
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

// TestIntegrationKongInstancesShareRateLimits checks that the Kong instances
// count against one limit (#138): lb takes turns between them, so with
// counters of their own the remaining count would go back up every other
// request, and with Redis unreachable (Kong lets requests through unlimited)
// the headers would be missing. The API's per-IP limit, counted per minute,
// is used: the fleet's is per second, so its count starts again too often.
// Other tests' requests from this address only make the count fall faster.
// Each Kong worker adds its count to Redis every 0.1 s (sync_rate, #190) and
// only then reads the shared count again, so the requests are spaced further
// apart than that.
func TestIntegrationKongInstancesShareRateLimits(t *testing.T) {
	s := integrationStack(t)
	// A minute's count starts again on the minute, so a sequence that
	// crosses one is tried again.
	var counts []int
	for range 3 {
		counts = counts[:0]
		for i := range 6 {
			if i > 0 {
				time.Sleep(250 * time.Millisecond)
			}
			// The API answers without a token with 401, after Kong counts it.
			resp, err := http.Get(s.url + "/v1/me") //nolint:gosec,noctx // test URL from the environment
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			n, err := strconv.Atoi(resp.Header.Get("X-RateLimit-Remaining-Minute"))
			if err != nil {
				t.Fatalf("X-RateLimit-Remaining-Minute = %q (status %d): Kong didn't count the request; is redis-ratelimit up?",
					resp.Header.Get("X-RateLimit-Remaining-Minute"), resp.StatusCode)
			}
			counts = append(counts, n)
		}
		falling := true
		for i := 1; i < len(counts); i++ {
			if counts[i] >= counts[i-1] {
				falling = false
			}
		}
		if falling {
			return
		}
	}
	if len(counts) > 0 && counts[len(counts)-1] == 0 {
		t.Fatalf("X-RateLimit-Remaining-Minute reached 0 (%v): this address used up API_RATE_LIMIT this minute; run the test again in a minute", counts)
	}
	t.Errorf("X-RateLimit-Remaining-Minute over consecutive requests through lb: %v, want it to fall every time", counts)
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

// kongHealthScript prints the Admin API's health of the upstream named by
// UPSTREAM, from inside a Kong container: the Admin API listens only there
// (on 127.0.0.1), and the image has resty but no curl or wget.
const kongHealthScript = `local http = require "resty.http"
local res, err = http.new():request_uri("http://127.0.0.1:8001/upstreams/" .. os.getenv("UPSTREAM") .. "/health")
if not res then ngx.log(ngx.ERR, err) ngx.exit(1) end
if res.status ~= 200 then ngx.log(ngx.ERR, res.status, " ", res.body) ngx.exit(1) end
ngx.print(res.body)`

// kongAddresses returns the addresses the Kong container kong has for
// upstream's targets, and how many of them pass its health check, as its
// Admin API reports them.
func kongAddresses(t *testing.T, kong, upstream string) (addresses, healthy int, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "exec", "-e", "UPSTREAM="+upstream, kong, //nolint:gosec // fixed command
		"resty", "-e", kongHealthScript).Output()
	if ee := (*exec.ExitError)(nil); errors.As(err, &ee) {
		// What the script logged (the Admin API's reply), not only "exit status 1".
		return 0, 0, fmt.Errorf("%w: %s", err, strings.TrimSpace(string(ee.Stderr)))
	} else if err != nil {
		return 0, 0, err
	}
	var health struct {
		Data []struct {
			Data struct {
				Addresses []struct {
					Health string `json:"health"`
				} `json:"addresses"`
			} `json:"data"`
		} `json:"data"`
	}
	if err := json.Unmarshal(out, &health); err != nil {
		return 0, 0, fmt.Errorf("%w: %s", err, out)
	}
	for _, target := range health.Data {
		for _, a := range target.Data.Addresses {
			addresses++
			if a.Health == "HEALTHY" {
				healthy++
			}
		}
	}
	return addresses, healthy, nil
}

// TestIntegrationKongUpstreamsHaveEveryInstance checks that every Kong
// instance balances across every ingest and API instance Prometheus scrapes,
// each passing its health check (#58, #138). Kong probes /healthz on the port
// it proxies to.
//
// Each Kong's health comes from its Admin API. Kong's Prometheus metric
// kong_upstream_target_health is turned off (#168): Kong 3.9 exports it only
// from nginx workers that have themselves proxied a request since Kong
// started, and Prometheus's connection to a Kong stays with one of them, so
// it was missing from most scrapes whatever Kong's health (#140).
func TestIntegrationKongUpstreamsHaveEveryInstance(t *testing.T) {
	s := integrationStack(t)
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Fatal("docker isn't on PATH: this test asks each Kong's Admin API, inside its container, for its upstreams' health")
	}
	// INGEST_TEST_ENV_FILE is infra/.env, next to the compose file.
	composeFile := filepath.Join(filepath.Dir(os.Getenv("INGEST_TEST_ENV_FILE")), "docker-compose.yml")
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	out, err := exec.CommandContext(ctx, docker, "compose", "-f", composeFile, "ps", "-q", "kong").Output() //nolint:gosec // fixed command
	cancel()
	if err != nil {
		t.Fatalf("listing the Kong containers: %v", err)
	}
	kongs := strings.Fields(string(out))
	if len(kongs) == 0 {
		t.Fatal("no Kong container is running; run `make up`")
	}
	// Every Kong Prometheus scrapes, up or not, must be running, so one that
	// has exited isn't skipped.
	targets, _, err := s.query(`count(up{job="kong"})`)
	if err != nil {
		t.Fatal(err)
	}
	if float64(len(kongs)) != targets {
		t.Fatalf("%d Kong containers are running, but Prometheus has %v Kong targets: want every Kong running", len(kongs), targets)
	}
	for upstream, job := range map[string]string{"ingest.upstream": "ingest", "api.upstream": "api", "api-live.upstream": "api"} {
		t.Run(upstream, func(t *testing.T) {
			deadline := time.Now().Add(30 * time.Second)
			for {
				instances, _, err := s.query(`count(up{job="` + job + `"} == 1)`)
				if err != nil {
					t.Fatal(err)
				}
				var lacking []string
				for _, kong := range kongs {
					addresses, healthy, err := kongAddresses(t, kong, upstream)
					if err != nil {
						t.Fatalf("asking Kong %s for %s's health: %v", kong[:12], upstream, err)
					}
					if float64(addresses) != instances || float64(healthy) != instances {
						lacking = append(lacking, fmt.Sprintf("Kong %s: %d addresses, %d healthy", kong[:12], addresses, healthy))
					}
				}
				if instances > 0 && len(lacking) == 0 {
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("after 30 s, want every Kong to have each of the %v instances of %s Prometheus scrapes as a healthy address: %v", instances, job, lacking)
				}
				time.Sleep(time.Second)
			}
		})
	}
}
