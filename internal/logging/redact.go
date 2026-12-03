package logging

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"reflect"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Redacted replaces the value of every attribute the policy doesn't allow.
const Redacted = "[REDACTED]"

// The redaction policy (see docs/logging.md). Keys are compared after
// normalizeKey, so "API_KEY", "apiKey" and "api-key" all match "apikey".
var (
	// secretKeyParts redact any key that contains one of them.
	secretKeyParts = []string{
		"password", "passwd", "secret", "token", "apikey", "auth", "bearer",
		"jwt", "session", "cookie", "credential", "privatekey", "dsn",
	}
	// sensitiveKeyParts redact any key that contains one of them: vitals
	// and personal details.
	sensitiveKeyParts = []string{"heartrate", "spo2", "temperature", "displayname"}
	// sensitiveKeys redact keys that match exactly (too short to match as
	// substrings without catching unrelated keys).
	sensitiveKeys = map[string]bool{"hr": true, "ward": true}
	// hashedKeyParts replace values with a keyed hash so log lines about the
	// same patient or device can be correlated without the raw ID. Plurals
	// such as patient_ids match too.
	hashedKeyParts = []string{"patientid", "deviceid"}

	// safeProtoFields are the only Protobuf fields logged as-is, by full name
	// so a same-named field in another message isn't allowed by accident.
	// Every other field is redacted (IDs are hashed), so a field added to the
	// schema later stays out of the logs until someone adds it here.
	safeProtoFields = map[protoreflect.FullName]bool{
		"pulsesync.v1.TelemetryFrame.seq":          true,
		"pulsesync.v1.TelemetryFrame.sent_at":      true,
		"pulsesync.v1.TelemetryFrame.ingested_at":  true,
		"pulsesync.v1.Alert.alert_id":              true,
		"pulsesync.v1.Alert.metric":                true,
		"pulsesync.v1.Alert.severity":              true,
		"pulsesync.v1.Alert.window":                true,
		"pulsesync.v1.Alert.hops":                  true,
		"pulsesync.v1.AlertCleared.alert_id":       true,
		"pulsesync.v1.AlertCleared.metric":         true,
		"pulsesync.v1.AlertCleared.severity":       true,
		"pulsesync.v1.AlertCleared.window":         true,
		"pulsesync.v1.AlertCleared.cleared_at":     true,
		"pulsesync.v1.HopTimestamps.sent_at":       true,
		"pulsesync.v1.HopTimestamps.ingested_at":   true,
		"pulsesync.v1.HopTimestamps.consumed_at":   true,
		"pulsesync.v1.HopTimestamps.detected_at":   true,
		"pulsesync.v1.HopTimestamps.dispatched_at": true,
		"pulsesync.v1.HopTimestamps.received_at":   true,
		"pulsesync.v1.DeviceStatus.last_seen_at":   true,
		"pulsesync.v1.DeviceStatus.state":          true,
		"pulsesync.v1.DeviceStatus.detected_at":    true,
	}
)

// maxLoggedMessages caps how many messages of a slice are rendered.
const maxLoggedMessages = 20

// normalizeKey lowercases k and keeps only ASCII letters and digits, so any
// separator ("patient:id", "patient\nid") is ignored. Keys that are already
// lowercase letters and digits are returned without allocating.
func normalizeKey(k string) string {
	for i := range len(k) {
		if !isKeyChar(k[i]) {
			var b strings.Builder
			for _, c := range []byte(strings.ToLower(k)) {
				if isKeyChar(c) {
					b.WriteByte(c)
				}
			}
			return b.String()
		}
	}
	return k
}

func isKeyChar(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') }

type rule int

const (
	keep rule = iota
	hashID
	redact
)

func classify(normKey string) rule {
	for _, p := range secretKeyParts {
		if strings.Contains(normKey, p) {
			return redact
		}
	}
	for _, p := range sensitiveKeyParts {
		if strings.Contains(normKey, p) {
			return redact
		}
	}
	if sensitiveKeys[normKey] {
		return redact
	}
	for _, p := range hashedKeyParts {
		if strings.Contains(normKey, p) {
			return hashID
		}
	}
	return keep
}

// ruleFor combines the attribute's own key with every enclosing group, since
// slog never passes group-valued attributes (including LogValuers that
// resolve to groups) to ReplaceAttr: slog.Group("password", ...) is only seen
// through its members' group path.
func ruleFor(groups []string, key string) rule {
	nk := normalizeKey(key)
	r := classify(nk)
	for _, g := range groups {
		ng := normalizeKey(g)
		r = max(r, classify(ng))
		// A group about a patient holds PHI: hash its ID, redact the rest.
		// A device group's ID is hashed; its other members follow the usual rules.
		switch ng {
		case "patient", "patients":
			if nk == "id" || nk == "ids" {
				r = max(r, hashID)
			} else {
				r = redact
			}
		case "device", "devices":
			if nk == "id" || nk == "ids" {
				r = max(r, hashID)
			}
		}
	}
	return r
}

// redactor applies the policy as a slog ReplaceAttr hook.
type redactor struct {
	hashKey []byte
}

func (r redactor) replaceAttr(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 && isBuiltin(a) {
		return a
	}
	switch ruleFor(groups, a.Key) {
	case redact:
		return slog.String(a.Key, Redacted)
	case hashID:
		return slog.Attr{Key: a.Key, Value: r.hashValue(a.Value)}
	}
	if a.Value.Kind() == slog.KindAny {
		return slog.Attr{Key: a.Key, Value: anyValue(a.Value.Any())}
	}
	return a
}

// isBuiltin reports whether a is one of the handler's own time, level or
// message attributes. The value's type is checked too, so a caller's
// slog.Any("msg", v) still goes through the policy.
func isBuiltin(a slog.Attr) bool {
	switch a.Key {
	case slog.TimeKey:
		return a.Value.Kind() == slog.KindTime
	case slog.LevelKey:
		_, ok := a.Value.Any().(slog.Level)
		return ok
	case slog.MessageKey:
		return a.Value.Kind() == slog.KindString
	}
	return false
}

// hash returns "h:" plus the first 16 hex characters of HMAC-SHA256(key, s).
func (r redactor) hash(s string) string {
	mac := hmac.New(sha256.New, r.hashKey)
	mac.Write([]byte(s))
	return "h:" + hex.EncodeToString(mac.Sum(nil))[:16]
}

// hashValue hashes an ID, or each element of a slice of IDs. Byte slices are
// one ID, not a slice of them. Pointers are followed; any other value under an
// ID key has no stable form to hash, so it is redacted.
func (r redactor) hashValue(v slog.Value) slog.Value {
	if v.Kind() != slog.KindAny {
		return slog.StringValue(r.hash(v.String()))
	}
	rv := deref(reflect.ValueOf(v.Any()))
	if s, ok := idString(rv); ok {
		return slog.StringValue(r.hash(s))
	}
	if rv.Kind() == reflect.Slice || rv.Kind() == reflect.Array {
		hashes := make([]string, rv.Len())
		for i := range hashes {
			s, ok := idString(deref(rv.Index(i)))
			if !ok {
				return slog.StringValue(Redacted)
			}
			hashes[i] = r.hash(s)
		}
		return slog.AnyValue(hashes)
	}
	return slog.StringValue(Redacted)
}

// maxDerefs bounds deref, so a pointer to itself can't loop forever.
const maxDerefs = 8

// deref follows pointers and interfaces to the value they hold. It returns
// the zero Value, which nothing hashes, if the chain is longer than maxDerefs.
func deref(rv reflect.Value) reflect.Value {
	for range maxDerefs {
		if (rv.Kind() != reflect.Pointer && rv.Kind() != reflect.Interface) || rv.IsNil() {
			return rv
		}
		rv = rv.Elem()
	}
	return reflect.Value{}
}

// idString formats a scalar or a byte slice or array the way slog.Value.String
// would, without calling any String method the type defines.
func idString(rv reflect.Value) (string, bool) {
	switch rv.Kind() {
	case reflect.String:
		return rv.String(), true
	case reflect.Bool:
		return strconv.FormatBool(rv.Bool()), true
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return strconv.FormatInt(rv.Int(), 10), true
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return strconv.FormatUint(rv.Uint(), 10), true
	case reflect.Float32, reflect.Float64:
		return strconv.FormatFloat(rv.Float(), 'g', -1, 64), true
	case reflect.Slice, reflect.Array:
		if rv.Type().Elem().Kind() != reflect.Uint8 {
			return "", false
		}
		// Byte by byte: reflect.Copy panics on a named element type.
		b := make([]byte, rv.Len())
		for i := range b {
			b[i] = byte(rv.Index(i).Uint()) //nolint:gosec // the element kind is Uint8
		}
		return string(b), true
	}
	return "", false
}

// emptyMessage stands in for a message with no fields set, which the handler
// would otherwise drop (it omits empty groups). It encodes as {}.
type emptyMessage struct{}

// anyValue decides how a value of slog.KindAny is logged. Protobuf messages
// are rendered with the field allowlist, alone or in a slice, and Protobuf
// enums by name. Errors are logged as their Error() text (which must not
// carry PHI; see docs/logging.md). Built-in scalars and slices of them are
// kept. Every other value is redacted: composites (structs, maps, []byte,
// slices of anything else) could hold anything, and a named type may encode
// itself with its own MarshalJSON or MarshalText. The handler runs the hook
// again on a rendered group's members, which applies the key rules to each
// field.
func anyValue(v any) slog.Value {
	rv := reflect.ValueOf(v)
	if v == nil || (rv.Kind() == reflect.Pointer && rv.IsNil()) {
		return slog.AnyValue(nil)
	}
	switch v := v.(type) {
	case emptyMessage:
		return slog.AnyValue(v)
	case proto.Message:
		return protoValue(v.ProtoReflect())
	case protoreflect.Enum:
		return enumValue(v.Descriptor(), v.Number())
	case error:
		return slog.StringValue(errorText(v))
	}

	t := rv.Type()
	switch {
	case isScalarKind(t.Kind()) && t.PkgPath() == "":
		return slog.AnyValue(v)
	case t.Kind() == reflect.Slice || t.Kind() == reflect.Array:
		elem := t.Elem()
		if elem.Implements(reflect.TypeFor[proto.Message]()) {
			return messagesValue(rv)
		}
		if t.PkgPath() == "" && elem.PkgPath() == "" && isScalarKind(elem.Kind()) && elem.Kind() != reflect.Uint8 {
			return slog.AnyValue(v)
		}
	}
	return slog.StringValue("[REDACTED " + t.String() + "]")
}

// errorText returns err.Error(). slog doesn't recover panics raised in
// ReplaceAttr, so a panicking Error method (such as *fs.PathError with a nil
// Err) is caught here. The panic value isn't logged, since it could carry data.
func errorText(err error) (s string) {
	defer func() {
		if recover() != nil {
			s = "[REDACTED error: Error() panicked]"
		}
	}()
	return err.Error()
}

// messagesValue renders a slice of messages as a group keyed by index. Only
// the first maxLoggedMessages are rendered, followed by the slice's length.
// An empty slice is logged as [].
func messagesValue(rv reflect.Value) slog.Value {
	n := rv.Len()
	if n == 0 {
		return slog.AnyValue([]string{})
	}
	attrs := make([]slog.Attr, 0, min(n, maxLoggedMessages)+1)
	for i := range min(n, maxLoggedMessages) {
		var m proto.Message
		if e := rv.Index(i); e.Kind() != reflect.Pointer || !e.IsNil() {
			m, _ = e.Interface().(proto.Message)
		}
		attrs = append(attrs, slog.Attr{Key: strconv.Itoa(i), Value: anyValue(m)})
	}
	if n > maxLoggedMessages {
		attrs = append(attrs, slog.Int("len", n))
	}
	return slog.GroupValue(attrs...)
}

// enumValue logs an enum by name, or by number if the value is unknown.
func enumValue(ed protoreflect.EnumDescriptor, n protoreflect.EnumNumber) slog.Value {
	if ev := ed.Values().ByNumber(n); ev != nil {
		return slog.StringValue(string(ev.Name()))
	}
	return slog.Int64Value(int64(n))
}

func isScalarKind(k reflect.Kind) bool {
	switch k {
	case reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64, reflect.String:
		return true
	}
	return false
}

// protoValue renders a message as a group: allowlisted fields as readable
// values, IDs raw (the key rules hash them), and everything else redacted.
// Unset fields are omitted; a message with none set is logged as {} and a nil
// message as null.
func protoValue(m protoreflect.Message) slog.Value {
	if !m.IsValid() {
		return slog.AnyValue(nil)
	}
	switch v := m.Interface().(type) {
	case *timestamppb.Timestamp:
		return slog.StringValue(v.AsTime().UTC().Format(time.RFC3339Nano))
	case *durationpb.Duration:
		return slog.StringValue(v.AsDuration().String())
	}

	fields := m.Descriptor().Fields()
	attrs := make([]slog.Attr, 0, fields.Len())
	for i := range fields.Len() {
		fd := fields.Get(i)
		if !m.Has(fd) {
			continue
		}
		name := string(fd.Name())
		switch {
		case classify(normalizeKey(name)) == hashID && fd.Kind() == protoreflect.StringKind && !fd.IsList():
			attrs = append(attrs, slog.String(name, m.Get(fd).String()))
		case !safeProtoFields[fd.FullName()] || fd.IsList() || fd.IsMap():
			attrs = append(attrs, slog.String(name, Redacted))
		case fd.Kind() == protoreflect.MessageKind:
			attrs = append(attrs, slog.Attr{Key: name, Value: protoValue(m.Get(fd).Message())})
		case fd.Kind() == protoreflect.EnumKind:
			attrs = append(attrs, slog.Attr{Key: name, Value: enumValue(fd.Enum(), m.Get(fd).Enum())})
		default:
			attrs = append(attrs, slog.Any(name, m.Get(fd).Interface()))
		}
	}
	if len(attrs) == 0 {
		return slog.AnyValue(emptyMessage{})
	}
	return slog.GroupValue(attrs...)
}
