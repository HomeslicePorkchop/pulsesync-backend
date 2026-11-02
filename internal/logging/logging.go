// Package logging builds the structured logger used by every PulseSync service.
//
// Every logger applies the redaction policy in docs/logging.md at all log
// levels. It catches what it can see by key and value type; the rules for code
// in that document cover the rest (message text, error strings).
package logging

import (
	"bytes"
	"crypto/rand"
	"io"
	"log/slog"
)

// New returns a JSON logger writing to w at the given level. Every record
// carries a "service" attribute so logs from different services can be told
// apart once aggregated.
//
// hashKey keys the hashes that replace patient and device IDs. If it is empty,
// a random key is used and a warning is logged: output stays redacted, but
// hashes won't match across processes.
func New(w io.Writer, service string, level slog.Level, hashKey []byte) *slog.Logger {
	random := len(hashKey) == 0
	if random {
		hashKey = make([]byte, 32)
		_, _ = rand.Read(hashKey) // never fails; see crypto/rand.Read
	}

	r := redactor{hashKey: bytes.Clone(hashKey)}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level, ReplaceAttr: r.replaceAttr})
	log := slog.New(h).With(slog.String("service", service))
	if random {
		log.Warn("LOG_HASH_KEY is not set; using a random key, so ID hashes won't match across services or restarts")
	}
	return log
}
