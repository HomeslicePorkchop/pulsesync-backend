// Command ingest validates device telemetry and produces it to Kafka.
package main

import (
	"fmt"
	"os"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/ingest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

func main() {
	// `ingest healthcheck` is the container healthcheck: the distroless image
	// has no shell or HTTP client to probe /healthz with.
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if err := ingest.Healthcheck(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	service.Main("ingest", ingest.Run)
}
