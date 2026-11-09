// Command api serves the read/config REST API and the live WebSocket feed.
package main

import (
	"fmt"
	"os"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/api"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
)

func main() {
	// `api healthcheck` is the container healthcheck: the distroless image
	// has no shell or HTTP client to probe /healthz with.
	if len(os.Args) == 2 && os.Args[1] == "healthcheck" {
		if err := api.Healthcheck(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	service.Main("api", api.Run)
}
