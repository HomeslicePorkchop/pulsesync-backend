package api

import (
	"encoding/base64"
	"testing"
	"time"
)

func TestAlertCursorRoundTrips(t *testing.T) {
	c := alertCursor{detectedAt: time.Date(2026, 12, 4, 12, 0, 0, 123456000, time.UTC), alertID: "0123456789abcdef0123456789abcdef"}
	got, ok := parseAlertCursor(c.String())
	if !ok || got == nil || !got.detectedAt.Equal(c.detectedAt) || got.alertID != c.alertID {
		t.Errorf("parseAlertCursor(%q) = %+v, %v; want %+v", c.String(), got, ok, c)
	}
	if got, ok := parseAlertCursor(""); !ok || got != nil {
		t.Errorf("parseAlertCursor(\"\") = %+v, %v; want no cursor", got, ok)
	}
}

func TestParseAlertCursorRejectsOthers(t *testing.T) {
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	for name, v := range map[string]string{
		"not base64":    "%%%",
		"padded":        enc("1.0123456789abcdef0123456789abcdef") + "==",
		"no separator":  enc("10123456789abcdef0123456789abcdef"),
		"not a time":    enc("soon.0123456789abcdef0123456789abcdef"),
		"time overflow": enc("99999999999999999999.0123456789abcdef0123456789abcdef"),
		"bad ID":        enc("1.not-an-alert"),
		"empty ID":      enc("1."),
	} {
		if c, ok := parseAlertCursor(v); ok || c != nil {
			t.Errorf("%s: parseAlertCursor(%q) = %+v, %v; want rejected", name, v, c, ok)
		}
	}
}
