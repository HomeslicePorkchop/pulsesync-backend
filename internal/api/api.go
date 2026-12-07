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
	"slices"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/health"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/service"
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
func Run(ctx context.Context, common config.Config, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	m := newMetrics()

	poolCfg, err := pgxpool.ParseConfig(string(cfg.DatabaseURL))
	if err != nil {
		return fmt.Errorf("api: database: %w", err)
	}
	// Up to 8 requests query at once; more wait for a connection. Fixed, not
	// pgx's default of one per CPU, so it stays within its user's connection
	// limit (#170).
	poolCfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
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
	h := newHub(m, cfg.OpenAlertsLookback())
	if err := h.refreshDirectory(ctx, st); err != nil {
		return fmt.Errorf("api: load directory: %w", err)
	}

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	kafkaAuth, err := cfg.Kafka.Opts()
	if err != nil {
		return fmt.Errorf("api: %w", err)
	}
	closeFeed, err := startFeed(runCtx, cfg.KafkaBrokers, kafkaAuth, h, cfg.OpenAlertsLookback(), cfg.MaxSkew, alertsig.NewKey(common.LogHashKey), m, log)
	if err != nil {
		return err
	}
	defer closeFeed()
	go staff.run(runCtx, cacheRefresh)
	go runEvery(runCtx, cacheRefresh, func() {
		if err := h.refreshDirectory(runCtx, st); err != nil && runCtx.Err() == nil {
			m.cacheErrors.WithLabelValues("directory").Inc()
			log.Warn("directory refresh failed; keeping the previous copy", slog.Any("error", err))
		}
	})

	auth := &authenticator{
		verifier: &verifier{keys: newGoogleKeys(), project: cfg.FirebaseProjectID, now: time.Now},
		staff:    staff,
		m:        m,
	}
	shuttingDown := make(chan struct{})
	lv := &live{hub: h, auth: auth, origins: cfg.LiveOrigins, authTimeout: liveAuthTimeout, closeTimeout: liveCloseTimeout, done: shuttingDown, m: m, log: log}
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
	opsSrv := service.OpsServer(cfg.MetricsAddr, ops)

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

// replayTimeout bounds how long startFeed waits to rebuild the open
// conditions before the API serves anyway.
const replayTimeout = 30 * time.Second

// startFeed starts the live feed's Kafka consumers, which run until ctx is
// cancelled, and returns once the feed has read the alerts and clears
// published within lookback before now, so the first acks report every open
// condition (#36). There's no consumer group: every API instance forwards
// every event to its own clients. Telemetry and device status start from the
// newest, since the feed is about what happens next. auth are the kafkaauth
// options. The returned func closes the clients.
func startFeed(ctx context.Context, brokers []string, auth []kgo.Opt, h *hub, lookback, maxSkew time.Duration, key alertsig.Key, m *metrics, log *slog.Logger) (func(), error) {
	start := time.Now()
	from := start.Add(-lookback).UnixMilli()
	var clients []*kgo.Client
	closeAll := func() {
		for _, cl := range clients {
			cl.Close()
		}
	}
	for _, c := range []struct {
		topics []string
		from   kgo.Offset
	}{
		{[]string{telemetryTopic, deviceStatusTopic}, kgo.NewOffset().AtEnd()},
		{[]string{alertsTopic, clearsTopic}, kgo.NewOffset().AfterMilli(from)},
	} {
		cl, err := kgo.NewClient(append(slices.Clip(auth),
			kgo.SeedBrokers(brokers...),
			kgo.ConsumeTopics(c.topics...),
			kgo.ConsumeResetOffset(c.from),
			kgo.FetchMaxWait(time.Second),
		)...)
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("api: kafka: %w", err)
		}
		clients = append(clients, cl)
		pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = cl.Ping(pingCtx)
		cancel()
		if err != nil {
			closeAll()
			return nil, fmt.Errorf("api: kafka: %w", err)
		}
	}

	listCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	adm := kadm.NewClient(clients[1])
	starts, err := adm.ListOffsetsAfterMilli(listCtx, from, alertsTopic, clearsTopic)
	if err == nil {
		err = starts.Error()
	}
	ends, endErr := adm.ListEndOffsets(listCtx, alertsTopic, clearsTopic)
	if err = errors.Join(err, endErr); err == nil {
		err = ends.Error()
	}
	if err != nil {
		closeAll()
		return nil, fmt.Errorf("api: kafka: list the alerts topics' offsets: %w", err)
	}
	if key == nil {
		log.Warn("LOG_HASH_KEY is not set; the live feed sends alerts without checking the workers signed them")
	} else {
		m.liveSignatures.Set(1)
	}
	f := newFeed(h, maxSkew, m, log)
	f.key = key
	f.replay = newReplay(starts, ends)
	for _, cl := range clients {
		go f.run(ctx, cl)
	}
	select {
	case <-f.replay.done:
		log.Info("open alert conditions rebuilt", slog.Duration("took", time.Since(start)), slog.Duration("lookback", lookback))
	case <-time.After(replayTimeout):
		log.Warn("open alert conditions not rebuilt in time; serving anyway, so acks may miss some until they alert again",
			slog.Duration("timeout", replayTimeout))
	case <-ctx.Done():
	}
	return closeAll, nil
}
