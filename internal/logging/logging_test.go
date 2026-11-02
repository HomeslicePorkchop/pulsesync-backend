package logging

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

var testKey = []byte("0123456789abcdef0123456789abcdef")

// logOne logs a single debug record with attrs and returns it decoded.
func logOne(t *testing.T, key []byte, attrs ...any) (string, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	New(&buf, "test", slog.LevelDebug, key).Debug("event", attrs...)
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	last := lines[len(lines)-1]
	var rec map[string]any
	if err := json.Unmarshal([]byte(last), &rec); err != nil {
		t.Fatalf("invalid JSON record %q: %v", last, err)
	}
	return last, rec
}

func TestNew(t *testing.T) {
	var buf bytes.Buffer
	log := New(&buf, "alerts", slog.LevelInfo, testKey)

	log.Debug("hidden")
	log.Info("hello", slog.Int("n", 1))

	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("expected exactly one JSON record, got %q: %v", buf.String(), err)
	}
	if rec["service"] != "alerts" {
		t.Errorf("service = %v, want %q", rec["service"], "alerts")
	}
	if rec["msg"] != "hello" {
		t.Errorf("msg = %v, want %q", rec["msg"], "hello")
	}
}

func TestSecretsAndSensitiveKeysAreRedacted(t *testing.T) {
	keys := []string{
		"password", "DB_PASSWORD", "apikey", "api_key", "apiKey", "X-Api-Key",
		"authorization", "Authorization", "fcm_token", "fcmToken", "id_token",
		"client_secret", "cookie", "credentials", "private_key",
		"heart_rate_bpm", "spo2_percent", "temperature_celsius", "display_name", "ward",
	}
	for _, k := range keys {
		t.Run(k, func(t *testing.T) {
			line, rec := logOne(t, testKey, slog.String(k, "CANARY"))
			if strings.Contains(line, "CANARY") {
				t.Fatalf("value leaked: %s", line)
			}
			if rec[k] != Redacted {
				t.Errorf("%s = %v, want %q", k, rec[k], Redacted)
			}
		})
	}
}

func TestRedactionAppliesToWithAndGroups(t *testing.T) {
	var buf bytes.Buffer
	log := New(&buf, "test", slog.LevelDebug, testKey).With(slog.String("api_key", "CANARY-WITH"))
	log.WithGroup("req").Debug("event", slog.String("authorization", "CANARY-GROUP"),
		slog.Group("frame", slog.Float64("spo2_percent", 87.5)))
	if out := buf.String(); strings.Contains(out, "CANARY") || strings.Contains(out, "87.5") {
		t.Fatalf("value leaked: %s", out)
	}
}

func TestOtherKeysPassThrough(t *testing.T) {
	_, rec := logOne(t, testKey, slog.String("topic", "telemetry"), slog.Int("partition", 3))
	if rec["topic"] != "telemetry" || rec["partition"] != float64(3) {
		t.Errorf("unrelated attributes changed: %v", rec)
	}
}

func TestIDsAreHashed(t *testing.T) {
	line, rec := logOne(t, testKey, slog.String("patient_id", "sim-pat-00001"), slog.String("deviceId", "sim-dev-00001"))
	if strings.Contains(line, "sim-pat-00001") || strings.Contains(line, "sim-dev-00001") {
		t.Fatalf("raw ID leaked: %s", line)
	}
	got, _ := rec["patient_id"].(string)
	if !strings.HasPrefix(got, "h:") || len(got) != len("h:")+16 {
		t.Errorf("patient_id = %q, want h: plus 16 hex characters", got)
	}

	_, again := logOne(t, testKey, slog.String("patient_id", "sim-pat-00001"))
	if again["patient_id"] != got {
		t.Errorf("same ID and key hashed differently: %v vs %v", again["patient_id"], got)
	}
	_, other := logOne(t, []byte("another-key-another-key-another!!"), slog.String("patient_id", "sim-pat-00001"))
	if other["patient_id"] == got {
		t.Error("different keys produced the same hash")
	}
}

func TestRandomKeyFallbackWarns(t *testing.T) {
	var buf bytes.Buffer
	New(&buf, "test", slog.LevelInfo, nil).Info("event", slog.String("patient_id", "sim-pat-00001"))
	out := buf.String()
	if !strings.Contains(out, "LOG_HASH_KEY is not set") {
		t.Errorf("missing fallback warning: %s", out)
	}
	if strings.Contains(out, "sim-pat-00001") {
		t.Errorf("raw ID leaked with random key: %s", out)
	}
}

func TestProtoMessagesAreRenderedSafely(t *testing.T) {
	sent := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	frame := &pulsesyncv1.TelemetryFrame{
		DeviceId:     "sim-dev-00042",
		PatientId:    "sim-pat-00042",
		Seq:          17,
		HeartRateBpm: proto.Float64(131.25),
		Spo2Percent:  proto.Float64(84.5),
		SentAt:       timestamppb.New(sent),
	}
	line, rec := logOne(t, testKey, slog.Any("frame", frame))
	for _, leak := range []string{"sim-dev-00042", "sim-pat-00042", "131.25", "84.5"} {
		if strings.Contains(line, leak) {
			t.Errorf("%s leaked: %s", leak, line)
		}
	}
	f, _ := rec["frame"].(map[string]any)
	if f["seq"] != float64(17) || f["sent_at"] != "2026-11-02T12:00:00Z" {
		t.Errorf("safe fields missing or wrong: %v", f)
	}
	if f["heart_rate_bpm"] != Redacted || !strings.HasPrefix(fmt.Sprint(f["device_id"]), "h:") {
		t.Errorf("unsafe fields not redacted/hashed: %v", f)
	}
	if _, ok := f["temperature_celsius"]; ok {
		t.Errorf("unset field should be omitted: %v", f)
	}

	alert := &pulsesyncv1.Alert{
		AlertId: "alert-1", Metric: pulsesyncv1.Metric_METRIC_SPO2, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL,
		Value: 84.5, Threshold: 90, Window: durationpb.New(30 * time.Second),
		Hops: &pulsesyncv1.HopTimestamps{SentAt: timestamppb.New(sent)},
	}
	line, rec = logOne(t, testKey, slog.Any("alert", alert))
	if strings.Contains(line, "84.5") {
		t.Errorf("alert value leaked: %s", line)
	}
	a, _ := rec["alert"].(map[string]any)
	hops, _ := a["hops"].(map[string]any)
	if a["metric"] != "METRIC_SPO2" || a["window"] != "30s" || hops["sent_at"] != "2026-11-02T12:00:00Z" {
		t.Errorf("enum, duration or nested timestamp not rendered: %v", a)
	}
}

// TestNoProtoFieldLeaks fills every field of every pulsesync.v1 message in
// the Protobuf registry with a distinctive value and checks that only
// allowlisted fields appear in the log. New messages and fields are covered
// automatically.
func TestNoProtoFieldLeaks(t *testing.T) {
	var msgs []protoreflect.MessageType
	protoregistry.GlobalTypes.RangeMessages(func(mt protoreflect.MessageType) bool {
		if mt.Descriptor().FullName().Parent() == "pulsesync.v1" {
			msgs = append(msgs, mt)
		}
		return true
	})
	if len(msgs) < 4 {
		t.Fatalf("found %d pulsesync.v1 messages in the registry, want at least 4", len(msgs))
	}
	for _, mt := range msgs {
		t.Run(string(mt.Descriptor().Name()), func(t *testing.T) {
			m := mt.New()
			canaries := map[string]protoreflect.FullName{}
			n := 700000
			fill(m, canaries, &n)
			if len(canaries) == 0 {
				t.Skip("message has no fields to check")
			}
			line, _ := logOne(t, testKey, slog.Any("msg_value", m.Interface()))
			for canary, field := range canaries {
				if !safeProtoFields[field] && strings.Contains(line, canary) {
					t.Errorf("field %s leaked its value %s: %s", field, canary, line)
				}
			}
		})
	}
}

// fill sets every field of m (scalars, enums, nested messages, lists, maps,
// one member per oneof) to unique values and records each value's text
// against the field's full name.
func fill(m protoreflect.Message, canaries map[string]protoreflect.FullName, n *int) {
	// Well-known types are rendered as formatted strings, not field by field.
	switch m.Interface().(type) {
	case *timestamppb.Timestamp, *durationpb.Duration:
		return
	}
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		if od := fd.ContainingOneof(); od != nil && !od.IsSynthetic() && m.WhichOneof(od) != nil {
			continue
		}
		switch {
		case fd.IsMap():
			k, kc, kok := scalar(fd.MapKey(), n)
			v, vc, vok := scalar(fd.MapValue(), n)
			if kok && vok {
				m.Mutable(fd).Map().Set(k.MapKey(), v)
				canaries[kc], canaries[vc] = fd.FullName(), fd.FullName()
			}
		case fd.IsList() && fd.Kind() == protoreflect.MessageKind:
			fill(m.Mutable(fd).List().AppendMutable().Message(), canaries, n)
		case fd.IsList():
			if v, c, ok := scalar(fd, n); ok {
				m.Mutable(fd).List().Append(v)
				canaries[c] = fd.FullName()
			}
		case fd.Kind() == protoreflect.MessageKind:
			fill(m.Mutable(fd).Message(), canaries, n)
		default:
			if v, c, ok := scalar(fd, n); ok {
				m.Set(fd, v)
				canaries[c] = fd.FullName()
			}
		}
	}
}

// scalar returns a unique value for a scalar or enum field and the text it
// would show up as in the log. Bools can't be made distinctive (ok=false).
func scalar(fd protoreflect.FieldDescriptor, n *int) (protoreflect.Value, string, bool) {
	*n += 1000
	v := *n
	switch fd.Kind() {
	case protoreflect.StringKind:
		s := fmt.Sprintf("CANARY%d", v)
		return protoreflect.ValueOfString(s), s, true
	case protoreflect.BytesKind:
		s := fmt.Sprintf("CANARY%d", v)
		return protoreflect.ValueOfBytes([]byte(s)), base64.StdEncoding.EncodeToString([]byte(s)), true
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(float64(v) + 0.5), fmt.Sprintf("%d.5", v), true
	case protoreflect.FloatKind:
		return protoreflect.ValueOfFloat32(float32(v)), fmt.Sprint(v), true
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(int32(v)), fmt.Sprint(v), true //nolint:gosec // v stays below 2^31
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(int64(v)), fmt.Sprint(v), true
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(uint32(v)), fmt.Sprint(v), true //nolint:gosec // v stays below 2^32
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(uint64(v)), fmt.Sprint(v), true //nolint:gosec // v is positive
	case protoreflect.EnumKind:
		vals := fd.Enum().Values()
		ev := vals.Get(vals.Len() - 1)
		return protoreflect.ValueOfEnum(ev.Number()), string(ev.Name()), ev.Number() != 0
	}
	return protoreflect.Value{}, "", false
}

type patientRecord struct{ id, name string }

// selfEncoder and encodingError encode themselves with MarshalJSON, which the
// handler would call if the redactor kept them.
type octet uint8

// valueErr has a value receiver, so calling Error on a nil *valueErr panics.
type valueErr struct{}

func (valueErr) Error() string { return "value error" }

type selfEncoder string

func (s selfEncoder) MarshalJSON() ([]byte, error) { return json.Marshal(string(s)) }

type encodingError struct{ Body string }

func (e encodingError) Error() string { return "decode failed" }
func (e encodingError) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct{ Body string }{e.Body})
}

func (p patientRecord) LogValue() slog.Value {
	return slog.GroupValue(slog.String("id", p.id), slog.String("name", p.name))
}

// TestBypassesFoundInReview covers every redaction bypass found while
// reviewing #17. Each case must keep all of its canaries out of the output.
func TestBypassesFoundInReview(t *testing.T) {
	frame := &pulsesyncv1.TelemetryFrame{DeviceId: "DEVLEAK", PatientId: "PATLEAK", HeartRateBpm: proto.Float64(131.25)}
	// []byte values are logged base64-encoded, so look for that form too.
	canaries := []string{"DEVLEAK", "PATLEAK", "131.25", "PWLEAK", "NAMELEAK", "TOKLEAK", base64.StdEncoding.EncodeToString([]byte("PATLEAK"))}
	cases := map[string][]any{
		"slice of protos":          {slog.Any("frames", []*pulsesyncv1.TelemetryFrame{frame, nil})},
		"map holding a proto":      {slog.Any("byid", map[string]any{"a": frame})},
		"struct wrapping a proto":  {slog.Any("req", struct{ Frame *pulsesyncv1.TelemetryFrame }{frame})},
		"group under a secret key": {slog.Group("password", slog.String("v", "PWLEAK"))},
		"group under an ID key":    {slog.Group("patient_id", slog.String("v", "PATLEAK"))},
		"patient group":            {slog.Group("patient", slog.String("id", "PATLEAK"), slog.String("name", "NAMELEAK"))},
		"LogValuer group":          {slog.Any("patient", patientRecord{"PATLEAK", "NAMELEAK"})},
		"WithGroup patient":        {slog.Group("req", slog.Group("patient", slog.String("name", "NAMELEAK")))},
		"http.Header":              {slog.Any("headers", http.Header{"Authorization": {"Bearer TOKLEAK"}})},
		"URL with password":        {slog.Any("target", &url.URL{Scheme: "postgres", User: url.UserPassword("u", "PWLEAK"), Host: "db"})},
		"raw bytes":                {slog.Any("body", []byte("PATLEAK"))},
		"plural IDs":               {slog.Any("patientIds", []string{"PATLEAK"})},
		"key with spaces":          {slog.String("patient id", "PATLEAK")},
		"vital variant":            {slog.Float64("heart_rate", 131.25)},
		"bearer and dsn":           {slog.String("bearer", "TOKLEAK"), slog.String("dsn", "postgres://u:PWLEAK@db")},
		"config struct":            {slog.Any("cfg", struct{ Key config.Secret }{config.Secret("PWLEAK")})},
		"config value":             {slog.Any("cfg", config.Config{Service: "x", LogHashKey: config.Secret("PWLEAK")})},
		"redacted sentinel as ID":  {slog.String("patient_id", Redacted)},
		"struct under msg":         {slog.Any("msg", struct{ Name string }{"NAMELEAK"})},
		"map under time":           {slog.Any("time", map[string]string{"pw": "PWLEAK"})},
		"proto under level":        {slog.Any("level", frame)},
		"named type with encoder":  {slog.Any("note", selfEncoder("NAMELEAK"))},
		"error with encoder":       {slog.Any("err", encodingError{"PATLEAK"})},
		"key with a colon":         {slog.String("patient:id", "PATLEAK")},
		"key with a newline":       {slog.String("api\nkey", "TOKLEAK")},
		"pointer under an ID key":  {slog.Any("device_id", &frame.DeviceId)},
		"proto under an ID key":    {slog.Any("patient_id", frame)},
		"struct under an ID key":   {slog.Any("patient_id", struct{ ID string }{"PATLEAK"})},
	}
	for name, attrs := range cases {
		t.Run(name, func(t *testing.T) {
			line, _ := logOne(t, testKey, attrs...)
			for _, c := range canaries {
				if strings.Contains(line, c) {
					t.Errorf("%s leaked: %s", c, line)
				}
			}
			if name == "redacted sentinel as ID" && !strings.Contains(line, `"patient_id":"h:`) {
				t.Errorf("an ID equal to the redaction marker must still be hashed: %s", line)
			}
		})
	}
}

func TestByteIDsAreHashedWhole(t *testing.T) {
	_, want := logOne(t, testKey, slog.String("device_id", "dev-1"))
	for name, v := range map[string]any{
		"[]byte":          []byte("dev-1"),
		"json.RawMessage": json.RawMessage("dev-1"),
		"byte array":      [5]byte{'d', 'e', 'v', '-', '1'},
		"named byte type": []octet{'d', 'e', 'v', '-', '1'},
	} {
		_, rec := logOne(t, testKey, slog.Any("device_id", v))
		if rec["device_id"] != want["device_id"] {
			t.Errorf("%s: device_id = %v, want the hash of the whole ID %v", name, rec["device_id"], want["device_id"])
		}
	}
	_, rec := logOne(t, testKey, slog.Any("device_ids", [][]byte{[]byte("dev-1")}))
	if fmt.Sprint(rec["device_ids"]) != fmt.Sprint([]any{want["device_id"]}) {
		t.Errorf("device_ids = %v, want [%v]", rec["device_ids"], want["device_id"])
	}
}

func TestIDKeysHashOnlyScalars(t *testing.T) {
	id := "dev-1"
	_, want := logOne(t, testKey, slog.String("device_id", id))
	_, rec := logOne(t, testKey, slog.Any("device_id", &id))
	if rec["device_id"] != want["device_id"] {
		t.Errorf("device_id = %v, want %v", rec["device_id"], want["device_id"])
	}
	for _, v := range []any{struct{ ID string }{"dev-1"}, &pulsesyncv1.TelemetryFrame{}, []any{"dev-1", map[string]int{}}} {
		_, rec = logOne(t, testKey, slog.Any("device_id", v))
		if rec["device_id"] != Redacted {
			t.Errorf("%T under an ID key = %v, want %s", v, rec["device_id"], Redacted)
		}
	}
}

func TestBuiltinAttributesAreKept(t *testing.T) {
	_, rec := logOne(t, testKey)
	if rec["msg"] != "event" || rec["level"] != "DEBUG" || rec["time"] == nil {
		t.Errorf("time, level and msg should be logged as-is: %v", rec)
	}
}

func TestEmptyValuesAreKept(t *testing.T) {
	line, _ := logOne(t, testKey,
		slog.Any("frame", &pulsesyncv1.TelemetryFrame{}),
		slog.Any("frames", []*pulsesyncv1.TelemetryFrame{}),
		slog.Any("alert", &pulsesyncv1.Alert{Hops: &pulsesyncv1.HopTimestamps{}}))
	for _, want := range []string{`"frame":{}`, `"frames":[]`, `"alert":{"hops":{}}`} {
		if !strings.Contains(line, want) {
			t.Errorf("missing %s: %s", want, line)
		}
	}
}

func TestMessageSlicesAreCapped(t *testing.T) {
	frames := make([]*pulsesyncv1.TelemetryFrame, maxLoggedMessages+5)
	for i := range frames {
		frames[i] = &pulsesyncv1.TelemetryFrame{Seq: uint32(i)} //nolint:gosec // i is small and non-negative
	}
	_, rec := logOne(t, testKey, slog.Any("frames", frames))
	got, _ := rec["frames"].(map[string]any)
	if len(got) != maxLoggedMessages+1 || got["len"] != float64(len(frames)) {
		t.Errorf("want %d frames plus len, got %d keys, len=%v", maxLoggedMessages, len(got), got["len"])
	}
}

func TestEnumsAreLoggedByName(t *testing.T) {
	_, rec := logOne(t, testKey, slog.Any("metric", pulsesyncv1.Metric_METRIC_SPO2), slog.Any("unknown", pulsesyncv1.Metric(99)))
	if rec["metric"] != "METRIC_SPO2" || rec["unknown"] != float64(99) {
		t.Errorf("metric = %v, unknown = %v; want METRIC_SPO2 and 99", rec["metric"], rec["unknown"])
	}
}

func TestNilPointersAreNull(t *testing.T) {
	_, rec := logOne(t, testKey, slog.Any("err", (*valueErr)(nil)), slog.Any("p", (*string)(nil)))
	for _, k := range []string{"err", "p"} {
		if v, ok := rec[k]; !ok || v != nil {
			t.Errorf("%s = %v (present=%v), want null", k, v, ok)
		}
	}
}

func TestPanickingErrorIsCaught(t *testing.T) {
	_, rec := logOne(t, testKey, slog.Any("err", &fs.PathError{Op: "open", Path: "p"}))
	if rec["err"] != "[REDACTED error: Error() panicked]" {
		t.Errorf("err = %v", rec["err"])
	}
}

func TestSelfReferentialPointerIsRedacted(t *testing.T) {
	var x any
	x = &x
	_, rec := logOne(t, testKey, slog.Any("device_id", x))
	if rec["device_id"] != Redacted {
		t.Errorf("device_id = %v, want %s", rec["device_id"], Redacted)
	}
}

func TestSafeCompositesPassThrough(t *testing.T) {
	_, rec := logOne(t, testKey, slog.Any("topics", []string{"telemetry", "alerts"}), slog.Any("err", errors.New("boom")))
	if fmt.Sprint(rec["topics"]) != "[telemetry alerts]" || rec["err"] != "boom" {
		t.Errorf("scalar slices and errors should be logged as-is: %v", rec)
	}
	_, rec = logOne(t, testKey, slog.Any("frames", []*pulsesyncv1.TelemetryFrame{{Seq: 5}}))
	frames, _ := rec["frames"].(map[string]any)
	first, _ := frames["0"].(map[string]any)
	if first["seq"] != float64(5) {
		t.Errorf("protos in a slice should be rendered with the allowlist: %v", rec)
	}
	_, rec = logOne(t, testKey, slog.Any("patient_ids", []string{"a", "b"}))
	ids, _ := rec["patient_ids"].([]any)
	if len(ids) != 2 || !strings.HasPrefix(fmt.Sprint(ids[0]), "h:") {
		t.Errorf("each ID in a slice should be hashed: %v", rec)
	}
}

func TestNilTimestampIsNull(t *testing.T) {
	_, rec := logOne(t, testKey, slog.Any("ts", (*timestamppb.Timestamp)(nil)))
	if v, ok := rec["ts"]; !ok || v != nil {
		t.Errorf("nil timestamp should be logged as null, got %v (present=%v)", v, ok)
	}
}

func TestHashKeyIsCopied(t *testing.T) {
	key := bytes.Clone(testKey)
	var buf bytes.Buffer
	log := New(&buf, "test", slog.LevelInfo, key)
	key[0] ^= 0xff
	log.Info("event", slog.String("patient_id", "sim-pat-00001"))
	_, want := logOne(t, testKey, slog.String("patient_id", "sim-pat-00001"))
	if !strings.Contains(buf.String(), fmt.Sprint(want["patient_id"])) {
		t.Error("changing the caller's key slice after New changed the hashes")
	}
}

func BenchmarkRedactedRecord(b *testing.B) {
	log := New(io.Discard, "bench", slog.LevelInfo, testKey)
	for b.Loop() {
		log.Info("frame accepted", "topic", "telemetry", "partition", 3, "seq", 17)
	}
}

func BenchmarkRedactedFrame(b *testing.B) {
	log := New(io.Discard, "bench", slog.LevelInfo, testKey)
	f := &pulsesyncv1.TelemetryFrame{DeviceId: "sim-dev-00001", PatientId: "sim-pat-00001", Seq: 17, HeartRateBpm: proto.Float64(72)}
	for b.Loop() {
		log.Info("frame accepted", slog.Any("frame", f))
	}
}
