// Command alerts deduplicates alerts and delivers them via FCM.
package main

import (
	"fmt"
	"os"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alerts"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

func main() {
	// `alerts healthcheck` is the container healthcheck: the distroless image
	// has no shell or HTTP client to probe /healthz with.
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if err := alerts.Healthcheck(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	service.Main("alerts", alerts.Run)
}
