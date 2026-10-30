// Command alerts deduplicates alerts and delivers them via FCM.
package main

import (
	"context"
	"log/slog"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

func main() {
	service.Main("alerts", run)
}

func run(ctx context.Context, _ config.Config, _ *slog.Logger) error {
	// TODO: implement the alerts service.
	<-ctx.Done()
	return nil
}
