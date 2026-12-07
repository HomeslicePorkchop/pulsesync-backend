package service

import (
	"net/http"
	"time"
)

// OpsServer returns the HTTP server for a service's ops endpoints (/metrics
// and /healthz) at addr. On an app VM the metrics port is published to the
// VPC for the data VM's Prometheus (#178), so every timeout is set, as for
// ingest's servers: without them a peer could hold any number of idle or
// half-sent connections open, each a file descriptor and a goroutine in the
// process that also serves Kafka, Redis and the database. A scrape is one
// small request and a response written within a second or two.
func OpsServer(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    8 << 10,
	}
}
