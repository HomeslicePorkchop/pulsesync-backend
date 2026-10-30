// Command ingest validates device telemetry and produces it to Kafka.
package main

import (
	"context"
	"log/slog"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

func main() {
	service.Main("ingest", run)
}

func run(ctx context.Context, _ config.Config, _ *slog.Logger) error {
	// TODO: implement the ingest service.
	<-ctx.Done()
	return nil
}
