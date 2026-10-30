// Package logging builds the structured logger used by every PulseSync service.
package logging

import (
	"io"
	"log/slog"
)

// New returns a JSON logger writing to w at the given level. Every record
// carries a "service" attribute so logs from different services can be told
// apart once aggregated.
func New(w io.Writer, service string, level slog.Level) *slog.Logger {
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})
	return slog.New(h).With(slog.String("service", service))
}
