package ingest

import (
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
)

// maxBodyBytes bounds a request body before it is decoded. A frame is about
// 100 bytes as Protobuf and 300 as JSON.
const maxBodyBytes = 4 << 10

// gatewayHeader carries the key Kong adds to every request it forwards to
// ingest. Kong removes any copy the client sent first.
const gatewayHeader = "X-PulseSync-Gateway-Key"

// statusClientClosed counts requests whose client went away while waiting
// for Kafka (nginx's convention). Nobody receives the response.
const statusClientClosed = 499

// produceFunc writes one record, keyed by device ID, and returns once Kafka
// has acknowledged it, or with an error once it gives up waiting.
type produceFunc func(ctx context.Context, key, value []byte) error

// handler serves POST /v1/telemetry: it decodes and validates a frame, checks
// the device against the registry, stamps ingested_at and produces the frame
// to Kafka. It replies 202 only after Kafka has acknowledged the frame.
type handler struct {
	produce produceFunc
	// gatewayKey must be in gatewayHeader, so only requests forwarded by Kong,
	// which checked the fleet's API key, are served (#80).
	gatewayKey []byte
	devices    interface {
		patientFor(deviceID string) (string, bool)
		fresh() bool
	}
	maxSkew time.Duration
	// staleRetryAfter is the Retry-After sent with registry_stale: nothing
	// changes before the next reload, so devices needn't retry sooner.
	staleRetryAfter time.Duration
	now             func() time.Time
	m               *metrics
	log             *slog.Logger
	failures        *failureLog
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	code, reason := h.handle(w, r)
	h.m.requests.WithLabelValues(strconv.Itoa(code)).Inc()
	if code == http.StatusAccepted {
		w.WriteHeader(code)
		return
	}
	switch code {
	case http.StatusMethodNotAllowed:
		w.Header().Set("Allow", http.MethodPost)
	case http.StatusServiceUnavailable:
		// A full buffer fails requests at once; ask clients to back off
		// rather than retry in a tight loop. A stale registry has set its own.
		if w.Header().Get("Retry-After") == "" {
			w.Header().Set("Retry-After", "1")
		}
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)
	_, _ = io.WriteString(w, reason+"\n")
}

// handle returns the response status and, for any status but 202, a fixed
// reason. Rejections are counted and logged at debug; the logger hashes the
// device ID. The decoder's own error is never logged or returned, because
// protojson errors echo the offending input.
func (h *handler) handle(w http.ResponseWriter, r *http.Request) (int, string) {
	// First, so a caller that bypassed Kong learns nothing else.
	if subtle.ConstantTimeCompare([]byte(r.Header.Get(gatewayHeader)), h.gatewayKey) != 1 {
		return h.reject(http.StatusForbidden, reasonNotFromGateway, nil)
	}
	if r.Method != http.MethodPost {
		return h.reject(http.StatusMethodNotAllowed, reasonMethod, nil)
	}
	unmarshal, ok := decoder(r.Header.Get("Content-Type"))
	if !ok {
		return h.reject(http.StatusUnsupportedMediaType, reasonMediaType, nil)
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			return h.reject(http.StatusRequestEntityTooLarge, reasonTooLarge, nil)
		}
		return h.reject(http.StatusBadRequest, reasonMalformed, nil)
	}
	frame := &pulsesyncv1.TelemetryFrame{}
	if err := unmarshal(body, frame); err != nil {
		return h.reject(http.StatusBadRequest, reasonMalformed, nil)
	}

	now := h.now()
	if reason := validate(frame, now, h.maxSkew); reason != "" {
		return h.reject(http.StatusBadRequest, reason, frame)
	}
	if !h.devices.fresh() {
		// Fail closed (#84): the registry can't say whether the device is
		// still assigned to this patient. 503, so devices retry later.
		w.Header().Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(h.staleRetryAfter.Seconds())))))
		return h.reject(http.StatusServiceUnavailable, reasonRegistryStale, frame)
	}
	patient, known := h.devices.patientFor(frame.GetDeviceId())
	switch {
	case !known:
		return h.reject(http.StatusForbidden, reasonUnknownDevice, frame)
	case patient != frame.GetPatientId():
		return h.reject(http.StatusForbidden, reasonPatientMismatch, frame)
	}

	// Always overwrite: the device must not choose its own ingest time.
	frame.IngestedAt = timestamppb.New(now)
	value, err := proto.Marshal(frame)
	if err != nil {
		h.log.Error("marshal frame", slog.Any("error", err))
		return http.StatusInternalServerError, "internal_error"
	}

	start := time.Now()
	err = h.produce(r.Context(), []byte(frame.GetDeviceId()), value)
	switch {
	case err != nil && r.Context().Err() != nil:
		// The client left; the frame stays queued for Kafka. Not a Kafka failure.
		h.m.produceDuration.WithLabelValues("abandoned").Observe(time.Since(start).Seconds())
		return statusClientClosed, "client_closed"
	case err != nil:
		h.m.produceDuration.WithLabelValues("error").Observe(time.Since(start).Seconds())
		h.failures.record(err)
		return http.StatusServiceUnavailable, "unavailable"
	}
	h.failures.recovered()
	h.m.produceDuration.WithLabelValues("ok").Observe(time.Since(start).Seconds())
	h.m.accepted.Inc()
	// Across two clocks: a negative transit is the device's clock running
	// ahead, not a latency.
	if transit := now.Sub(frame.GetSentAt().AsTime()); transit >= 0 {
		h.m.transitDelay.Observe(transit.Seconds())
	} else {
		h.m.transitNegative.Inc()
	}
	return http.StatusAccepted, ""
}

// reject counts and logs a rejection and returns the reply. Every 403 reason
// replies "forbidden", so the reply doesn't reveal which device IDs are
// registered; the metric and the debug log keep the detail.
func (h *handler) reject(code int, reason string, frame *pulsesyncv1.TelemetryFrame) (int, string) {
	h.m.rejected.WithLabelValues(reason).Inc()
	if h.log.Enabled(context.Background(), slog.LevelDebug) {
		attrs := []any{slog.String("reason", reason)}
		if frame != nil {
			attrs = append(attrs, slog.String("device_id", frame.GetDeviceId()))
		}
		h.log.Debug("frame rejected", attrs...)
	}
	switch code {
	case http.StatusForbidden:
		return code, "forbidden"
	case http.StatusServiceUnavailable:
		return code, "unavailable"
	}
	return code, reason
}

// failureLog logs Kafka failures without flooding the log during an outage:
// the first failure, then at most one summary per interval with the number
// of failures since, and a final line with the rest once a frame succeeds
// again. The metrics count every failure.
type failureLog struct {
	log   *slog.Logger
	every time.Duration

	// failing is set while failures haven't been followed by a success, so
	// the success path only takes the lock at the end of an outage.
	failing atomic.Bool
	mu      sync.Mutex
	last    time.Time
	missed  int
}

func (f *failureLog) record(err error) {
	f.mu.Lock()
	f.failing.Store(true)
	now := time.Now()
	if !f.last.IsZero() && now.Sub(f.last) < f.every {
		f.missed++
		f.mu.Unlock()
		return
	}
	missed := f.missed
	f.last, f.missed = now, 0
	f.mu.Unlock()
	f.log.Warn("produce to Kafka failed", slog.Any("error", err), slog.Int("failures_not_logged", missed))
}

// recovered ends an outage: it logs the failures not yet logged, and resets
// the interval so the next outage's first failure is logged at once.
func (f *failureLog) recovered() {
	if !f.failing.Load() {
		return
	}
	f.mu.Lock()
	if !f.failing.Load() {
		f.mu.Unlock()
		return
	}
	missed := f.missed
	f.failing.Store(false)
	f.last, f.missed = time.Time{}, 0
	f.mu.Unlock()
	f.log.Info("produce to Kafka recovered", slog.Int("failures_not_logged", missed))
}

// decoder picks the unmarshaller for a Content-Type: Protobuf, or JSON for
// debugging. Unknown Protobuf fields are dropped at every level, so a client
// can't pass uninspected bytes on to Kafka; JSON with unknown fields is
// rejected.
func decoder(contentType string) (func([]byte, proto.Message) error, bool) {
	mt, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return nil, false
	}
	switch mt {
	case "application/x-protobuf", "application/protobuf":
		return proto.UnmarshalOptions{DiscardUnknown: true}.Unmarshal, true
	case "application/json":
		return protojson.Unmarshal, true
	}
	return nil, false
}
