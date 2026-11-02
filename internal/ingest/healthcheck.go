package ingest

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"time"
)

// Healthcheck probes the running service's /healthz on INGEST_METRICS_ADDR,
// for the container healthcheck. A wildcard listen address is probed on
// loopback.
func Healthcheck() error {
	host, port, err := net.SplitHostPort(env("INGEST_METRICS_ADDR", ":9101"))
	if err != nil {
		return fmt.Errorf("healthcheck: %w", err)
	}
	if ip := net.ParseIP(host); host == "" || (ip != nil && ip.IsUnspecified()) {
		host = "127.0.0.1"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+net.JoinHostPort(host, port)+"/healthz", nil)
	if err != nil {
		return fmt.Errorf("healthcheck: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return fmt.Errorf("healthcheck: %w", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck: status %d", resp.StatusCode)
	}
	return nil
}
