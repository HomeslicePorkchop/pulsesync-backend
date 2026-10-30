// Command workers consumes telemetry from Kafka and evaluates sliding windows and rules.
package main

import (
	"context"
	"log/slog"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

func main() {
	service.Main("workers", run)
}

func run(ctx context.Context, _ config.Config, _ *slog.Logger) error {
	// TODO: implement the workers service.
	<-ctx.Done()
	return nil
}
