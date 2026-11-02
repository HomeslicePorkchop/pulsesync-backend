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

// The integration tests run against the stack from `make up`: the ingest
// container, Kafka and Postgres with the simulated devices registered. Run
// them with `make test-integration`; they're skipped otherwise.
type stack struct {
	url, metricsURL string
	brokers         []string
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	s := stack{
		url:        os.Getenv("INGEST_TEST_URL"),
		metricsURL: os.Getenv("INGEST_TEST_METRICS_URL"),
		brokers:    strings.Split(os.Getenv("KAFKA_TEST_BROKERS"), ","),
	}
	if s.url == "" || s.metricsURL == "" || s.brokers[0] == "" {
		t.Skip("needs the stack from `make up`; run `make test-integration`")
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

func (s stack) post(t *testing.T, contentType string, body []byte) (int, string) {
	t.Helper()
	resp, err := http.Post(s.url+"/v1/telemetry", contentType, bytes.NewReader(body)) //nolint:gosec,noctx // test URL from the environment
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var reply bytes.Buffer
	_, _ = reply.ReadFrom(resp.Body)
	return resp.StatusCode, strings.TrimSpace(reply.String())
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
