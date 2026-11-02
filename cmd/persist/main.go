// Command persist stores validated telemetry from Kafka in TimescaleDB.
package main

import (
	"fmt"
	"os"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/persist"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

func main() {
	// `persist healthcheck` is the container healthcheck: the distroless image
	// has no shell or HTTP client to probe /healthz with.
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if err := persist.Healthcheck(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	service.Main("persist", persist.Run)
}
