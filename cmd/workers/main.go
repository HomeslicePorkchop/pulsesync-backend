// Command workers consumes telemetry from Kafka and keeps each patient's
// sliding windows of vitals in Redis.
package main

import (
	"fmt"
	"os"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/workers"
)

func main() {
	// `workers healthcheck` is the container healthcheck: the distroless image
	// has no shell or HTTP client to probe /healthz with.
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if err := workers.Healthcheck(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	service.Main("workers", workers.Run)
}
