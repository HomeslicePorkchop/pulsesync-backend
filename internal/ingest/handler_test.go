package ingest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

type staticDevices map[string]string

func (d staticDevices) patientFor(id string) (string, bool) {
	p, ok := d[id]
	return p, ok
}

func (staticDevices) fresh() bool { return true }

type record struct{ key, value []byte }

// testGatewayKey is the key the test handler expects from Kong.
var testGatewayKey = []byte(strings.Repeat("k", minGatewayKeyLen))

// fromGateway sets the header Kong adds to requests it forwards.
func fromGateway(req *http.Request) *http.Request {
	req.Header.Set(gatewayHeader, string(testGatewayKey))
	return req
}

// newTestHandler returns a handler whose produced records are appended to
// *got. produceErr, if set, fails every produce.
func newTestHandler(got *[]record, produceErr error) *handler {
	return &handler{
		produce: func(_ context.Context, key, value []byte) error {
			if produceErr != nil {
				return produceErr
			}
			*got = append(*got, record{key, value})
			return nil
		},
		gatewayKey: testGatewayKey,
		devices:    staticDevices{"sim-dev-00001": "sim-pat-00001"},
		maxSkew:    5 * time.Minute,
		now:        func() time.Time { return testNow },
		m:          newMetrics(),
		log:        slog.New(slog.DiscardHandler),
		failures:   &failureLog{log: slog.New(slog.DiscardHandler), every: time.Minute},
	}
}

func post(t *testing.T, h http.Handler, contentType string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := fromGateway(httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/telemetry", bytes.NewReader(body)))
	req.Header.Set("Content-Type", contentType)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func marshal(t *testing.T, f *pulsesyncv1.TelemetryFrame) []byte {
	t.Helper()
	return marshalMsg(t, f)
}

func marshalMsg(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAcceptedFrameIsProducedKeyedByDevice(t *testing.T) {
	var got []record
	h := newTestHandler(&got, nil)
	f := validFrame()
	f.IngestedAt = timestamppb.New(time.Unix(0, 0)) // a device-chosen value must be overwritten
	body := marshal(t, f)
	body = append(body, 0xf8, 0x07, 0x01) // unknown field 127, varint 1
	// And an unknown field inside a nested message (sent_at).
	sentAt := proto.Clone(f.SentAt).(*timestamppb.Timestamp)
	sentAt.ProtoReflect().SetUnknown(protowire.AppendString(protowire.AppendTag(nil, 99, protowire.BytesType), "SMUGGLED"))
	body = protowire.AppendTag(body, 7, protowire.BytesType)
	body = protowire.AppendBytes(body, marshalMsg(t, sentAt))

	rec := post(t, h, "application/x-protobuf", body)
	if rec.Code != http.StatusAccepted || rec.Body.Len() != 0 {
		t.Fatalf("status = %d, body %q; want 202 and no body", rec.Code, rec.Body)
	}
	if len(got) != 1 || string(got[0].key) != "sim-dev-00001" {
		t.Fatalf("produced %d records (%v), want one keyed by sim-dev-00001", len(got), got)
	}
	var out pulsesyncv1.TelemetryFrame
	if err := proto.Unmarshal(got[0].value, &out); err != nil {
		t.Fatal(err)
	}
	if !out.GetIngestedAt().AsTime().Equal(testNow) {
		t.Errorf("ingested_at = %v, want the server clock %v", out.GetIngestedAt().AsTime(), testNow)
	}
	if len(out.ProtoReflect().GetUnknown()) != 0 || bytes.Contains(got[0].value, []byte("SMUGGLED")) {
		t.Error("unknown fields were passed on to Kafka")
	}
	f.IngestedAt = out.IngestedAt
	if !proto.Equal(&out, f) {
		t.Errorf("produced frame differs from the request beyond ingested_at:\n got %v\nwant %v", &out, f)
	}
	if v := testutil.ToFloat64(h.m.accepted); v != 1 {
		t.Errorf("accepted counter = %v, want 1", v)
	}
}

// TestTransitDelay checks sent_at to ingested_at is measured for accepted
// frames (#11), and a frame from a device whose clock is ahead is counted
// apart rather than as a latency.
func TestTransitDelay(t *testing.T) {
	var got []record
	h := newTestHandler(&got, nil)
	late, early := validFrame(), validFrame() // sent 1 s before testNow
	early.SentAt = timestamppb.New(testNow.Add(2 * time.Second))
	for _, f := range []*pulsesyncv1.TelemetryFrame{late, early} {
		if rec := post(t, h, "application/x-protobuf", marshal(t, f)); rec.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202", rec.Code)
		}
	}
	if n := testutil.CollectAndCount(h.m.transitDelay); n != 1 {
		t.Fatalf("transit delay has %d series, want 1", n)
	}
	var pb dto.Metric
	if err := h.m.transitDelay.Write(&pb); err != nil {
		t.Fatal(err)
	}
	if c, sum := pb.GetHistogram().GetSampleCount(), pb.GetHistogram().GetSampleSum(); c != 1 || sum != 1 {
		t.Errorf("transit delay = %d observations summing to %v s, want one of 1 s", c, sum)
	}
	if v := testutil.ToFloat64(h.m.transitNegative); v != 1 {
		t.Errorf("transit negative = %v, want 1", v)
	}
}

func TestProtobufAliasIsAccepted(t *testing.T) {
	var got []record
	h := newTestHandler(&got, nil)
	if rec := post(t, h, "application/protobuf", marshal(t, validFrame())); rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%q), want 202", rec.Code, rec.Body)
	}
}

func TestJSONIsAccepted(t *testing.T) {
	var got []record
	h := newTestHandler(&got, nil)
	body, err := protojson.Marshal(validFrame())
	if err != nil {
		t.Fatal(err)
	}
	if rec := post(t, h, "application/json; charset=utf-8", body); rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d (%q), want 202", rec.Code, rec.Body)
	}
	if len(got) != 1 {
		t.Fatalf("produced %d records, want 1", len(got))
	}
}

func TestRejections(t *testing.T) {
	withFrame := func(modify func(*pulsesyncv1.TelemetryFrame)) []byte {
		f := validFrame()
		modify(f)
		b, _ := proto.Marshal(f)
		return b
	}
	tests := []struct {
		name        string
		method      string
		contentType string
		body        []byte
		code        int
		reason      string
	}{
		{"GET", http.MethodGet, "application/x-protobuf", nil, http.StatusMethodNotAllowed, reasonMethod},
		{"no content type", "", "", withFrame(func(*pulsesyncv1.TelemetryFrame) {}), http.StatusUnsupportedMediaType, reasonMediaType},
		{"text/plain", "", "text/plain", []byte("hi"), http.StatusUnsupportedMediaType, reasonMediaType},
		{"too large", "", "application/x-protobuf", make([]byte, maxBodyBytes+1), http.StatusRequestEntityTooLarge, reasonTooLarge},
		{"garbage", "", "application/x-protobuf", []byte{0xff, 0xff, 0xff}, http.StatusBadRequest, reasonMalformed},
		{"JSON with unknown field", "", "application/json", []byte(`{"deviceId":"sim-dev-00001","bogus":1}`), http.StatusBadRequest, reasonMalformed},
		{"invalid vital", "", "application/x-protobuf", withFrame(func(f *pulsesyncv1.TelemetryFrame) { f.Spo2Percent = proto.Float64(150) }), http.StatusBadRequest, reasonSpO2},
		{"unknown device", "", "application/x-protobuf", withFrame(func(f *pulsesyncv1.TelemetryFrame) { f.DeviceId = "sim-dev-00002" }), http.StatusForbidden, reasonUnknownDevice},
		{"wrong patient", "", "application/x-protobuf", withFrame(func(f *pulsesyncv1.TelemetryFrame) { f.PatientId = "sim-pat-00002" }), http.StatusForbidden, reasonPatientMismatch},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got []record
			h := newTestHandler(&got, nil)
			method := tt.method
			if method == "" {
				method = http.MethodPost
			}
			req := fromGateway(httptest.NewRequestWithContext(t.Context(), method, "/v1/telemetry", bytes.NewReader(tt.body)))
			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			// Every 403 reason replies "forbidden"; the metric keeps the reason.
			reply := tt.reason
			if tt.code == http.StatusForbidden {
				reply = "forbidden"
			}
			if rec.Code != tt.code || strings.TrimSpace(rec.Body.String()) != reply {
				t.Errorf("got %d %q, want %d %q", rec.Code, rec.Body, tt.code, reply)
			}
			if len(got) != 0 {
				t.Error("a rejected frame was produced")
			}
			if v := testutil.ToFloat64(h.m.rejected.WithLabelValues(tt.reason)); v != 1 {
				t.Errorf("rejected{reason=%q} = %v, want 1", tt.reason, v)
			}
		})
	}
}

// Only requests Kong forwarded, carrying its key, are served (#80). The check
// comes first, so a caller that bypassed Kong learns nothing about the frame
// or the method.
func TestRequestsNotFromGatewayAreRefused(t *testing.T) {
	for name, tt := range map[string]struct {
		method string
		key    *string
	}{
		"no key":          {http.MethodPost, nil},
		"empty key":       {http.MethodPost, new("")},
		"wrong key":       {http.MethodPost, new(strings.Repeat("x", minGatewayKeyLen))},
		"key prefix":      {http.MethodPost, new(string(testGatewayKey[:minGatewayKeyLen-1]))},
		"key and more":    {http.MethodPost, new(string(testGatewayKey) + "k")},
		"GET without key": {http.MethodGet, nil},
	} {
		t.Run(name, func(t *testing.T) {
			var got []record
			h := newTestHandler(&got, nil)
			req := httptest.NewRequestWithContext(t.Context(), tt.method, "/v1/telemetry", bytes.NewReader(marshal(t, validFrame())))
			req.Header.Set("Content-Type", "application/x-protobuf")
			if tt.key != nil {
				req.Header.Set(gatewayHeader, *tt.key)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden || strings.TrimSpace(rec.Body.String()) != "forbidden" {
				t.Errorf("got %d %q, want 403 \"forbidden\"", rec.Code, rec.Body)
			}
			if len(got) != 0 {
				t.Error("a frame that didn't come through Kong was produced")
			}
			if v := testutil.ToFloat64(h.m.rejected.WithLabelValues(reasonNotFromGateway)); v != 1 {
				t.Errorf("rejected{reason=%q} = %v, want 1", reasonNotFromGateway, v)
			}
		})
	}
}

func TestRejectionDoesNotEchoInput(t *testing.T) {
	var got []record
	h := newTestHandler(&got, nil)
	rec := post(t, h, "application/json", []byte(`{"heartRateBpm":"CANARY"}`))
	if body, _ := io.ReadAll(rec.Body); bytes.Contains(body, []byte("CANARY")) {
		t.Errorf("response echoes the request: %q", body)
	}
}

func TestProduceFailureIs503(t *testing.T) {
	var got []record
	h := newTestHandler(&got, errors.New("broker down"))
	rec := post(t, h, "application/x-protobuf", marshal(t, validFrame()))
	if rec.Code != http.StatusServiceUnavailable || strings.Contains(rec.Body.String(), "broker") {
		t.Errorf("got %d %q, want 503 without the internal error", rec.Code, rec.Body)
	}
	if v := testutil.ToFloat64(h.m.accepted); v != 0 {
		t.Errorf("accepted counter = %v, want 0", v)
	}
}

func TestClientLeavingIsNotAKafkaFailure(t *testing.T) {
	var logs bytes.Buffer
	h := newTestHandler(nil, nil)
	h.failures.log = slog.New(slog.NewTextHandler(&logs, nil))
	h.produce = func(ctx context.Context, _, _ []byte) error {
		<-ctx.Done()
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(t.Context())
	req := fromGateway(httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/telemetry", bytes.NewReader(marshal(t, validFrame()))))
	req.Header.Set("Content-Type", "application/x-protobuf")
	cancel()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != statusClientClosed || logs.Len() != 0 {
		t.Errorf("got %d and log %q, want %d and no Kafka failure logged", rec.Code, logs.String(), statusClientClosed)
	}
	if histogramCount(t, h.m.produceDuration, "abandoned") != 1 || histogramCount(t, h.m.produceDuration, "error") != 0 ||
		testutil.ToFloat64(h.m.requests.WithLabelValues("499")) != 1 {
		t.Error("a client leaving should be counted as abandoned, under status 499")
	}
}

func TestUnavailableAsksClientsToBackOff(t *testing.T) {
	h := newTestHandler(nil, errors.New("broker down"))
	rec := post(t, h, "application/x-protobuf", marshal(t, validFrame()))
	if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" {
		t.Errorf("got %d with Retry-After %q, want 503 with Retry-After 1", rec.Code, rec.Header().Get("Retry-After"))
	}
}

// TestStaleRegistryRejectsFrames checks ingest fails closed once the device
// registry is older than its maximum age (#84), and accepts frames again once
// a reload succeeds.
func TestStaleRegistryRejectsFrames(t *testing.T) {
	var got []record
	h := newTestHandler(&got, nil)
	now := testNow
	clock := func() time.Time { return now }
	loadErr := error(nil)
	load := func(context.Context) (map[string]string, error) {
		return map[string]string{"sim-dev-00001": "sim-pat-00001"}, loadErr
	}
	reg, err := newRegistry(t.Context(), load, time.Minute, clock, h.m, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	h.devices = reg
	h.staleRetryAfter = 30 * time.Second

	now = testNow.Add(time.Minute) // exactly the maximum age: still fresh
	if rec := post(t, h, "application/x-protobuf", marshal(t, validFrame())); rec.Code != http.StatusAccepted {
		t.Fatalf("at the maximum age: status = %d (%q), want 202", rec.Code, rec.Body)
	}

	now = testNow.Add(time.Minute + time.Nanosecond)
	rec := post(t, h, "application/x-protobuf", marshal(t, validFrame()))
	if rec.Code != http.StatusServiceUnavailable || rec.Body.String() != "unavailable\n" || rec.Header().Get("Retry-After") != "30" {
		t.Errorf("past the maximum age: got %d %q, Retry-After %q; want 503 \"unavailable\", Retry-After 30 (the refresh interval)",
			rec.Code, rec.Body, rec.Header().Get("Retry-After"))
	}
	if len(got) != 1 {
		t.Errorf("produced %d records, want only the first", len(got))
	}
	if v := testutil.ToFloat64(h.m.rejected.WithLabelValues(reasonRegistryStale)); v != 1 {
		t.Errorf("registry_stale rejections = %v, want 1", v)
	}

	// A failed reload leaves it stale; a successful one makes it fresh again.
	loadErr = errors.New("database down")
	if err := reg.refresh(t.Context()); err == nil || reg.fresh() {
		t.Fatalf("after a failed reload: refresh() = %v, fresh() = %v; want an error and stale", err, reg.fresh())
	}
	loadErr = nil
	if err := reg.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if rec := post(t, h, "application/x-protobuf", marshal(t, validFrame())); rec.Code != http.StatusAccepted {
		t.Errorf("after a successful reload: status = %d (%q), want 202", rec.Code, rec.Body)
	}
}

func histogramCount(t *testing.T, vec *prometheus.HistogramVec, label string) uint64 {
	t.Helper()
	var m dto.Metric
	if err := vec.WithLabelValues(label).(prometheus.Metric).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount()
}

func TestFailureLogIsThrottled(t *testing.T) {
	var logs bytes.Buffer
	f := &failureLog{log: slog.New(slog.NewTextHandler(&logs, nil)), every: time.Hour}
	for range 5 {
		f.record(errors.New("broker down"))
	}
	if n := strings.Count(logs.String(), "produce to Kafka failed"); n != 1 {
		t.Errorf("logged %d lines for 5 failures within the interval, want 1", n)
	}
	f.last = time.Now().Add(-2 * time.Hour)
	f.record(errors.New("broker down"))
	if !strings.Contains(logs.String(), "failures_not_logged=4") {
		t.Errorf("the next line should count the 4 failures not logged: %s", logs.String())
	}
}

func TestFailureLogReportsRecovery(t *testing.T) {
	var logs bytes.Buffer
	f := &failureLog{log: slog.New(slog.NewTextHandler(&logs, nil)), every: time.Hour}
	f.recovered() // no outage: nothing to log
	if logs.Len() != 0 {
		t.Fatalf("logged without an outage: %s", logs.String())
	}
	for range 3 {
		f.record(errors.New("broker down"))
	}
	f.recovered()
	f.recovered()
	if n := strings.Count(logs.String(), "produce to Kafka recovered"); n != 1 || !strings.Contains(logs.String(), "failures_not_logged=2") {
		t.Errorf("want one recovery line counting the 2 failures not logged: %s", logs.String())
	}
	logs.Reset()
	f.record(errors.New("broker down again"))
	if !strings.Contains(logs.String(), "broker down again") {
		t.Errorf("the next outage's first failure should be logged at once: %q", logs.String())
	}
}

// TestHealthzWhileDraining checks the /healthz Kong probes fails once ingest
// is draining, so Kong takes it out of the rotation before it stops (#138).
func TestHealthzWhileDraining(t *testing.T) {
	var draining atomic.Bool
	h := healthz(&draining)
	for _, want := range []int{http.StatusOK, http.StatusServiceUnavailable} {
		rec := httptest.NewRecorder()
		h(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil))
		if rec.Code != want {
			t.Errorf("draining %t: /healthz = %d, want %d", draining.Load(), rec.Code, want)
		}
		draining.Store(true)
	}
}
