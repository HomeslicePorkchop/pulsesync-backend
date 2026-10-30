// Command api serves the read/config REST API and the live WebSocket feed.
package main

import (
	"context"
	"log/slog"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

func main() {
	service.Main("api", run)
}

func run(ctx context.Context, _ config.Config, _ *slog.Logger) error {
	// TODO: implement the api service.
	<-ctx.Done()
	return nil
}
