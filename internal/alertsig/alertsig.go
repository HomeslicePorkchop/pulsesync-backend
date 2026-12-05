// Package alertsig signs the alerts the stream workers publish, so the
// persist service, the API's live feed and the alert service take only
// alerts the workers raised (#39): any Kafka user allowed to produce to the
// alerts topic could otherwise write a patient's alert history, show alerts
// on dashboards or push them to phones.
package alertsig

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"math"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
)

// Key signs and verifies alerts. A nil Key signs nothing.
type Key []byte

// NewKey derives the signing key from LOG_HASH_KEY, which the workers and
// persist share, so it's never the key of the logger's hashes or of alert
// IDs. It returns nil if secret is empty.
func NewKey(secret config.Secret) Key {
	if len(secret) == 0 {
		return nil
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte("pulsesync/alert-mac/v1"))
	return mac.Sum(nil)
}

// Sign sets a's mac. It does nothing with a nil Key.
func (k Key) Sign(a *pulsesyncv1.Alert) {
	if k == nil {
		return
	}
	a.Mac = k.sum(a)
}

// Verify reports whether a's mac is k's signature of a.
func (k Key) Verify(a *pulsesyncv1.Alert) bool {
	return k != nil && hmac.Equal(a.GetMac(), k.sum(a))
}

// sum is the HMAC of every field persist stores, each a varint or
// length-prefixed, so no two alerts encode alike.
func (k Key) sum(a *pulsesyncv1.Alert) []byte {
	var b []byte
	for _, s := range []string{a.GetAlertId(), a.GetPatientId()} {
		b = binary.AppendVarint(b, int64(len(s)))
		b = append(b, s...)
	}
	b = binary.AppendVarint(b, int64(a.GetMetric()))
	b = binary.AppendVarint(b, int64(a.GetSeverity()))
	b = binary.BigEndian.AppendUint64(b, math.Float64bits(a.GetValue()))
	b = binary.BigEndian.AppendUint64(b, math.Float64bits(a.GetThreshold()))
	b = binary.AppendVarint(b, a.GetWindow().GetSeconds())
	b = binary.AppendVarint(b, int64(a.GetWindow().GetNanos()))
	for _, t := range []interface {
		GetSeconds() int64
		GetNanos() int32
	}{a.GetHops().GetSentAt(), a.GetHops().GetDetectedAt()} {
		b = binary.AppendVarint(b, t.GetSeconds())
		b = binary.AppendVarint(b, int64(t.GetNanos()))
	}
	mac := hmac.New(sha256.New, k)
	mac.Write(b)
	return mac.Sum(nil)
}
