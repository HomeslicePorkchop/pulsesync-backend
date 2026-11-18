// Package api implements the read/config API (#12): REST endpoints for wards,
// patients, devices, thresholds and telemetry history, and a live WebSocket
// feed of telemetry, alerts and device status. Every request is
// authenticated with a Firebase ID token from a user on the staff list.
package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/health"
)

const (
	// cacheRefresh is how often the staff list and the device and ward
	// directory are reloaded.
	cacheRefresh = 30 * time.Second
	// shutdownTimeout bounds how long in-flight requests get to finish. The
	// compose stop_grace_period must be longer.
	shutdownTimeout = 10 * time.Second
)

// Healthcheck probes the running service's /healthz on API_METRICS_ADDR, for
// the container healthcheck.
func Healthcheck() error {
	return health.Check(env("API_METRICS_ADDR", ":9104"))
}

// Run is the API's service.RunFunc.
func Run(ctx context.Context, _ config.Config, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	m := newMetrics()

	pool, err := pgxpool.New(ctx, string(cfg.DatabaseURL))
	if err != nil {
		return fmt.Errorf("api: database: %w", err)
	}
	defer pool.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = pool.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("api: database: %w", err)
	}
	st := newStore(pool)
	staff, err := newStaffCache(ctx, loadStaff(pool), m, log)
	if err != nil {
		return err
	}
	h := newHub(m)
	if err := h.refreshDirectory(ctx, st); err != nil {
		return fmt.Errorf("api: load directory: %w", err)
	}

	// No consumer group: every API instance forwards every event to its own
	// clients, from the newest, since the feed is about what happens next.
	kafka, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
		kgo.ConsumeTopics(telemetryTopic, alertsTopic, deviceStatusTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.FetchMaxWait(time.Second),
	)
	if err != nil {
		return fmt.Errorf("api: kafka: %w", err)
	}
	defer kafka.Close()
	pingCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	err = kafka.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("api: kafka: %w", err)
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go staff.run(runCtx, cacheRefresh)
	go runEvery(runCtx, cacheRefresh, func() {
		if err := h.refreshDirectory(runCtx, st); err != nil && runCtx.Err() == nil {
			m.cacheErrors.WithLabelValues("directory").Inc()
			log.Warn("directory refresh failed; keeping the previous copy", slog.Any("error", err))
		}
	})
	go newFeed(h, cfg.MaxSkew, m, log).run(runCtx, kafka)

	auth := &authenticator{
		verifier: &verifier{keys: newGoogleKeys(), project: cfg.FirebaseProjectID, now: time.Now},
		staff:    staff,
		m:        m,
	}
	shuttingDown := make(chan struct{})
	lv := &live{hub: h, auth: auth, origins: cfg.LiveOrigins, authTimeout: liveAuthTimeout, done: shuttingDown, m: m, log: log}
	handler, _ := routes(&handlers{store: st, now: time.Now, maxSkew: cfg.MaxSkew, m: m, log: log}, auth, lv, m)
	// Kong's health checks probe this port, as they can't use another one.
	// Kong doesn't route /healthz, and it's left out of the request metrics.
	public := http.NewServeMux()
	public.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	public.Handle("/", handler)
	apiSrv := &http.Server{
		Addr: cfg.Addr, Handler: public,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 30 * time.Second, IdleTimeout: 2 * time.Minute,
		// No WriteTimeout: it would cut off live feed connections, which set
		// their own per-message deadline.
	}
	ops := http.NewServeMux()
	ops.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
	ops.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	opsSrv := &http.Server{Addr: cfg.MetricsAddr, Handler: ops, ReadHeaderTimeout: 5 * time.Second}

	serveErr := make(chan error, 2)
	for _, srv := range []*http.Server{apiSrv, opsSrv} {
		ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", srv.Addr)
		if err != nil {
			return fmt.Errorf("api: listen on %s: %w", srv.Addr, err)
		}
		go func() {
			if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
				serveErr <- fmt.Errorf("api: serve %s: %w", srv.Addr, err)
			}
		}()
	}
	log.Info("serving", slog.String("addr", cfg.Addr), slog.String("metrics_addr", cfg.MetricsAddr),
		slog.String("firebase_project", cfg.FirebaseProjectID))

	select {
	case <-ctx.Done():
	case err = <-serveErr:
	}
	// Live connections are hijacked, so Shutdown doesn't wait for them; tell
	// them to close (1001), let REST requests drain, then wait for the live
	// connections' closing handshakes.
	close(shuttingDown)
	h.closeAll(closeReason{code: 1001, reason: "server shutting down", metric: "shutdown"})
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	for _, srv := range []*http.Server{apiSrv, opsSrv} {
		if serr := srv.Shutdown(shutdownCtx); serr != nil {
			err = errors.Join(err, serr)
		}
	}
	return errors.Join(err, lv.wait(shutdownCtx))
}
