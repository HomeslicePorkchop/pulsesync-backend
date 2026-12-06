// Package alerts implements the alert service (#10): it consumes the alerts
// topic in a consumer group, drops alerts it has already dispatched, and
// pushes each new one through Firebase Cloud Messaging to the phones and
// browsers of everyone following the patient (internal/recipients).
package alerts

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/alertsig"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/config"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/health"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/recipients"
)

// Topic is the Kafka topic alerts are consumed from.
const Topic = "alerts"

const (
	// stepTimeout bounds one attempt at a Redis, database or FCM call, and
	// commitTimeout one offset commit. They run without the service's
	// context, so shutdown never abandons a call half way.
	stepTimeout   = 5 * time.Second
	commitTimeout = 5 * time.Second
	// maxBackoff caps the wait between retries, unless FCM asks for longer.
	maxBackoff = 5 * time.Second
	// maxRetryAfter caps how long a Retry-After from FCM is honoured; past
	// the push deadline it ends the push anyway.
	maxRetryAfter = time.Minute
	// pushDeadline bounds the time spent pushing one alert. Pushes not
	// settled by then count as timed_out and the alert is marked dispatched,
	// so an FCM outage or one slow recipient can't hold up every later alert
	// on the partition; a condition that lasts alerts again every
	// WORKERS_ALERT_RENOTIFY (5 min) anyway.
	pushDeadline = 30 * time.Second
	// minAttempt is the least time left before a push's deadline worth
	// starting another attempt with.
	minAttempt = 250 * time.Millisecond
	// batchBudget is how long into a batch a new alert may still be
	// started; the rest are left for the next poll (see consumer.run).
	// rebalanceTimeout is the group's: a batch mustn't run past it, or the
	// instance is dropped from the group and another one dispatches the
	// same alerts at the same time. While Redis, Postgres and FCM answer, the
	// worst batch is the budget plus one alert: its four Redis and database
	// steps (5 s each) and pushes (30 s, each attempt including its token
	// fetch bounded by the deadline), 65 s in all. During a Redis or
	// Postgres outage those steps retry until it ends, as the workers' do,
	// so a batch can outlast it then.
	batchBudget      = 15 * time.Second
	rebalanceTimeout = 90 * time.Second
	// sendConcurrency bounds the pushes of one alert in flight at once.
	sendConcurrency = 8
	// backlogInterval is how often the consumer group's lag is measured.
	backlogInterval = 5 * time.Second
)

// Healthcheck probes the running service's /healthz on ALERTS_METRICS_ADDR,
// for the container healthcheck.
func Healthcheck() error {
	return health.Check(env("ALERTS_METRICS_ADDR", ":9105"))
}

// Run is the alert service's service.RunFunc.
func Run(ctx context.Context, common config.Config, log *slog.Logger) error {
	cfg, err := LoadConfig()
	if err != nil {
		return err
	}
	m := newMetrics()

	snd, err := newSender(ctx, cfg, m, log)
	if err != nil {
		return err
	}

	redis.SetLogger(redisLogger{log})
	rdb := redis.NewClient(&redis.Options{
		Addr:                     cfg.RedisAddr,
		Password:                 string(cfg.RedisPassword),
		ContextTimeoutEnabled:    true,
		PoolSize:                 2,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
	})
	defer func() { _ = rdb.Close() }()
	pingCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = rdb.Ping(pingCtx).Err()
	cancel()
	if err != nil {
		return fmt.Errorf("alerts: redis: %w", err)
	}

	poolCfg, err := pgxpool.ParseConfig(string(cfg.DatabaseURL))
	if err != nil {
		return fmt.Errorf("alerts: database: %w", err)
	}
	poolCfg.MaxConns = 2
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("alerts: database: %w", err)
	}
	defer pool.Close()
	pingCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	err = pool.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("alerts: database: %w", err)
	}

	auth, err := cfg.Kafka.Opts()
	if err != nil {
		return fmt.Errorf("alerts: %w", err)
	}
	commits := &kafkagroup.Commits{}
	kafka, err := newKafkaClient(cfg.KafkaBrokers, cfg.Group, Topic, commits, m.groupErrors.Inc, auth...)
	if err != nil {
		return fmt.Errorf("alerts: %w", err)
	}
	defer kafka.Close()
	pingCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
	err = kafka.Ping(pingCtx)
	cancel()
	if err != nil {
		return fmt.Errorf("alerts: kafka: %w", err)
	}

	ops := http.NewServeMux()
	ops.Handle("GET /metrics", promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{}))
	var fcmDown atomic.Bool
	// Unhealthy while pushes fail for reasons that would fail every push (a
	// revoked key, a missing role, a wrong endpoint), so the container shows
	// it rather than every alert quietly going nowhere. Only a push FCM
	// accepts clears it, so after a fix it stays unhealthy until the next
	// alert (or a restart): nothing else shows FCM will take pushes again.
	ops.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if fcmDown.Load() {
			http.Error(w, "FCM refuses the service's requests; see alerts_pushes_total{result=\"service_error\"}", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	srv := &http.Server{Addr: cfg.MetricsAddr, Handler: ops, ReadHeaderTimeout: 5 * time.Second}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.MetricsAddr)
	if err != nil {
		return fmt.Errorf("alerts: listen on %s: %w", cfg.MetricsAddr, err)
	}
	serveErr := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("alerts: serve %s: %w", cfg.MetricsAddr, err)
		}
	}()

	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go kafkagroup.MeasureLag(runCtx, kadm.NewClient(kafka), cfg.Group, backlogInterval, m.backlog.Set, m.backlogErrors.Inc)
	registry := recipients.New(pool)
	go purgeStaleTokens(runCtx, registry, purgeInterval, m, log)

	key := alertsig.NewKey(common.LogHashKey)
	if key == nil {
		log.Warn("LOG_HASH_KEY is not set; pushing alerts without checking the workers signed them")
	} else {
		m.signatures.Set(1)
	}
	log.Info("consuming", slog.String("topic", Topic), slog.String("group", cfg.Group),
		slog.Bool("dry_run", isDryRun(snd)), slog.String("metrics_addr", cfg.MetricsAddr))
	c := &consumer{
		kafka:       kafka,
		commits:     commits,
		batchSize:   cfg.BatchSize,
		batchBudget: batchBudget,
		key:         key,
		d: &dispatcher{
			dedupe:       redisDedupe{rdb: rdb, prefix: dedupePrefix, ttl: cfg.DedupeFor},
			recipients:   registry,
			hops:         pgHops{pool: pool},
			sender:       snd,
			fcmDown:      &fcmDown,
			pushDeadline: pushDeadline,
			maxAge:       cfg.MaxAlertAge(),
			now:          time.Now,
			m:            m,
			log:          log,
		},
		m:   m,
		log: log,
	}
	consumeErr := make(chan error, 1)
	go func() { consumeErr <- c.run(runCtx) }()

	select {
	case err = <-consumeErr:
	case err = <-serveErr:
		stop()
		err = errors.Join(err, <-consumeErr)
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if serr := srv.Shutdown(shutdownCtx); serr != nil {
		err = errors.Join(err, serr)
	}
	return err
}

// newKafkaClient returns the alert service's client in group, consuming
// topic. A partition the group has never committed starts at its oldest
// alert, as every later owner of it does too, so an alert an instance took
// but didn't commit before the partition moved is still pushed by the next
// owner (#119). A new group therefore reads the topic's retained alerts;
// pushing those would only alarm people about the past, so the dispatcher
// drops alerts older than its maxAge. The consumer lag is then the plain
// count of alerts not yet committed (kafkagroup.MeasureLag). opts are added
// to the client's options, e.g. the Kafka user.
func newKafkaClient(brokers []string, group, topic string, commits *kafkagroup.Commits, groupErrors func(), opts ...kgo.Opt) (*kgo.Client, error) {
	return kafkagroup.NewClient(brokers, group, topic, kgo.NewOffset().AtStart(), kgo.RewindOffset(time.Minute), groupErrors,
		append(slices.Clip(opts), kgo.RebalanceTimeout(rebalanceTimeout),
			kgo.OnPartitionsRevoked(commits.Revoked),
			kgo.OnPartitionsLost(commits.Revoked))...)
}

// newSender returns the FCM client for cfg's service account key, or for the
// application default credentials with FCM_CREDENTIALS=adc, or a dry run that
// logs each push if there's neither. Credentials that are set but unusable,
// or belong to another Firebase project, stop the service: silently not
// pushing alerts would be worse.
func newSender(ctx context.Context, cfg Config, m *metrics, log *slog.Logger) (sender, error) {
	var key []byte
	if cfg.CredentialsFile != "" {
		var err error
		key, err = os.ReadFile(cfg.CredentialsFile)
		if err != nil {
			return nil, fmt.Errorf("alerts: read FCM_CREDENTIALS_FILE (it must be readable by the service's user): %w", err)
		}
	}
	// Compose always sets FCM_CREDENTIALS_FILE, to /dev/null without a key,
	// so only a key in it counts as set.
	hasKey := len(strings.TrimSpace(string(key))) != 0
	if cfg.UseADC && hasKey {
		return nil, errors.New("alerts: set FCM_CREDENTIALS=adc or a key in FCM_CREDENTIALS_FILE, not both")
	}
	if !cfg.UseADC && !hasKey {
		m.dryRun.Set(1)
		log.Warn("no Firebase service account key (FCM_CREDENTIALS_FILE) and FCM_CREDENTIALS isn't adc: dry run, pushes are logged, not sent")
		return dryRun{sent: func(_ recipients.Recipient, msg message) {
			m.pushes.WithLabelValues("dry_run").Inc()
			log.Info("push not sent (dry run)", slog.String("alert_id", msg.alertID), slog.String("severity", severityLabel(msg.severity)))
		}}, nil
	}
	// The token source fetches access tokens with the client in this
	// context; without one it would use http.DefaultClient, with no timeout.
	// (The metadata server's token source uses its own client, with no
	// context: tokenWithin and each push's deadline bound how long a fetch is
	// waited for, not the fetch itself.)
	tokenCtx := context.WithValue(context.WithoutCancel(ctx), oauth2.HTTPClient, &http.Client{Timeout: stepTimeout})
	what := "the service account key"
	var creds *google.Credentials
	if cfg.UseADC {
		what = "the application default credentials"
		var err error
		if creds, err = adcCredentials(ctx, tokenCtx); err != nil {
			return nil, err
		}
		source := "the metadata server's service account"
		if creds.JSON != nil {
			source = "a service account key from GOOGLE_APPLICATION_CREDENTIALS or gcloud's well-known file"
		}
		log.Info("FCM access tokens come from the application default credentials (FCM_CREDENTIALS=adc)", slog.String("source", source))
	} else {
		var err error
		creds, err = google.CredentialsFromJSONWithType(tokenCtx, key, google.ServiceAccount, fcmScope)
		if err != nil {
			// The error can quote the file; say only what's wrong with it.
			return nil, errors.New("alerts: FCM_CREDENTIALS_FILE isn't a service account key")
		}
	}
	if creds.ProjectID != cfg.FirebaseProjectID {
		return nil, fmt.Errorf("alerts: %s are for project %q, not FIREBASE_PROJECT_ID %q", what, creds.ProjectID, cfg.FirebaseProjectID)
	}
	// Credentials Google refuses (a 4xx: a revoked key, its account deleted,
	// or no service account attached to the VM) stop the service now rather
	// than at the first alert. If Google can't be reached or has an error of
	// its own, start anyway: pushes are retried, and fail the health check
	// if the credentials are refused.
	if _, err := tokenWithin(ctx, creds.TokenSource); err != nil {
		if _, refused := keyRefused(err); refused {
			return nil, fmt.Errorf("alerts: Google refused %s: %w", what, err)
		}
		log.Warn("couldn't fetch an access token for FCM yet; pushes will retry", slog.Any("error", err))
	}
	// Each request carries the access token, so never follow a redirect
	// with it; FCM doesn't redirect.
	client := &http.Client{
		Timeout:       stepTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if cfg.FCMEndpoint != defaultFCMEndpoint {
		log.Warn("pushes go to a non-default FCM_ENDPOINT", slog.String("endpoint", cfg.FCMEndpoint))
	}
	return &fcmClient{http: client, tokens: creds.TokenSource, endpoint: cfg.FCMEndpoint, project: cfg.FirebaseProjectID}, nil
}

func isDryRun(s sender) bool {
	_, ok := s.(dryRun)
	return ok
}

// dedupeStore remembers which alerts have been dispatched.
type dedupeStore interface {
	dispatched(ctx context.Context, alertID string) (bool, error)
	markDispatched(ctx context.Context, alertID string) error
}

// dedupePrefix starts the alert service's dedupe keys in Redis.
const dedupePrefix = "alert-dispatched:"

// redisDedupe keeps a key per dispatched alert, for ttl. There's no claim
// before sending: each partition is normally handled by one instance at a
// time, and a batch finishes within the group's rebalance timeout (see
// pushDeadline), so two instances don't dispatch the same alert at once. An
// instance that stalls for the 2 s session timeout (kafkagroup) is the
// exception: it finishes its batch while the partitions' new owner handles the
// same alerts, so both may push one. That, and an instance stopping between
// pushing and marking, push an alert again, which beats not at all.
type redisDedupe struct {
	rdb    *redis.Client
	prefix string
	ttl    time.Duration
}

func (r redisDedupe) key(alertID string) string { return r.prefix + "{" + alertID + "}" }

func (r redisDedupe) dispatched(ctx context.Context, alertID string) (bool, error) {
	n, err := r.rdb.Exists(ctx, r.key(alertID)).Result()
	return n > 0, err
}

func (r redisDedupe) markDispatched(ctx context.Context, alertID string) error {
	return r.rdb.Set(ctx, r.key(alertID), "1", r.ttl).Err()
}

// recipientStore finds and prunes a patient's push recipients.
type recipientStore interface {
	ForPatient(ctx context.Context, patientID string) ([]recipients.Recipient, error)
	Remove(ctx context.Context, tokens ...string) (int64, error)
}

// dispatcher pushes alerts to their recipients.
type dispatcher struct {
	dedupe     dedupeStore
	recipients recipientStore
	hops       hopStore
	sender     sender
	// fcmDown is set while pushes fail at the service level (see
	// sendError.serviceLevel), and cleared by a push FCM accepts.
	fcmDown *atomic.Bool
	// pushDeadline bounds pushing one alert (the pushDeadline constant).
	pushDeadline time.Duration
	// maxAge is how long after its detected_at an alert is still pushed
	// (Config.MaxAlertAge).
	maxAge time.Duration
	now    func() time.Time
	m      *metrics
	log    *slog.Logger
}

// dispatch records a's hops and pushes a to everyone following its patient,
// unless it was dispatched already or detected more than maxAge ago, then
// removes the tokens FCM rejected and marks a dispatched. Each step is retried until it succeeds, and each push until
// FCM accepts it, refuses it for good, or pushDeadline passes. It returns
// false only if ctx is cancelled first, leaving a undispatched, to be
// delivered again.
func (d *dispatcher) dispatch(ctx context.Context, a *pulsesyncv1.Alert) bool {
	// Debug, not Warn: a new group's first start drops every retained
	// alert, and alerts_expired_total (AlertsExpired) reports them.
	if age := d.now().Sub(a.GetHops().GetDetectedAt().AsTime()); age > d.maxAge {
		d.m.expired.Inc()
		d.log.Debug("alert not pushed: detected too long ago", slog.String("alert_id", a.GetAlertId()),
			slog.Duration("age", age.Truncate(time.Second)), slog.Duration("max_age", d.maxAge))
		return true
	}
	var done bool
	if !d.retry(ctx, "dedupe check", func(ctx context.Context) error {
		var err error
		done, err = d.dedupe.dispatched(ctx, a.GetAlertId())
		return err
	}) {
		return false
	}
	if done {
		d.m.duplicates.Inc()
		return true
	}
	var to []recipients.Recipient
	if !d.retry(ctx, "recipients lookup", func(ctx context.Context) error {
		var err error
		to, err = d.recipients.ForPatient(ctx, a.GetPatientId())
		return err
	}) {
		return false
	}
	a = proto.CloneOf(a)
	if a.Hops == nil {
		a.Hops = &pulsesyncv1.HopTimestamps{}
	}
	now := d.now()
	a.Hops.DispatchedAt = timestamppb.New(now)
	msg, err := newMessage(a)
	if err != nil {
		// Can't happen for a decoded Alert; skip rather than retry forever.
		d.log.Error("alert not dispatched: can't encode its push", slog.String("alert_id", a.GetAlertId()), slog.Any("error", err))
		d.m.invalid.Inc()
		return true
	}
	d.recordHops(ctx, a)

	stale, ok := d.pushAll(ctx, to, msg, time.Now().Add(d.pushDeadline))
	// Even if stopped part way: some pushes may have gone out.
	d.markHopsPushed(ctx, a.GetAlertId())
	if !ok {
		return false
	}
	// removed can be fewer than len(stale): tokens already gone are ignored.
	var removed int64
	if len(stale) > 0 && !d.retry(ctx, "token removal", func(ctx context.Context) error {
		n, err := d.recipients.Remove(ctx, stale...)
		if err == nil {
			removed = n
			d.m.tokensRemoved.Add(float64(n))
		}
		return err
	}) {
		return false
	}
	if !d.retry(ctx, "mark dispatched", func(ctx context.Context) error {
		return d.dedupe.markDispatched(ctx, a.GetAlertId())
	}) {
		return false
	}
	d.m.dispatched.WithLabelValues(severityLabel(a.GetSeverity())).Inc()
	if detected := a.GetHops().GetDetectedAt(); detected.IsValid() {
		d.m.dispatchDelay.Observe(now.Sub(detected.AsTime()).Seconds())
	}
	if len(to) == 0 {
		d.m.noRecipients.Inc()
	}
	// Not "tokens_removed": the log redacts any key with "token" in it (#60).
	d.log.Info("alert dispatched", slog.String("alert_id", a.GetAlertId()), slog.Int("recipients", len(to)), slog.Int64("registrations_removed", removed))
	return true
}

// pushAll pushes msg to every recipient, a few at a time, until deadline,
// and returns the tokens FCM said are no longer valid. It returns false if
// ctx is cancelled before every push is settled.
func (d *dispatcher) pushAll(ctx context.Context, to []recipients.Recipient, msg message, deadline time.Time) (stale []string, ok bool) {
	var (
		mu        sync.Mutex
		wg        sync.WaitGroup
		cancelled bool
	)
	slots := make(chan struct{}, sendConcurrency)
	for _, r := range to {
		slots <- struct{}{}
		if ctx.Err() != nil { // shutting down: start no more pushes
			<-slots
			mu.Lock()
			cancelled = true
			mu.Unlock()
			break
		}
		wg.Add(1)
		go func() {
			defer func() { <-slots; wg.Done() }()
			remove, settled := d.push(ctx, r, msg, deadline)
			mu.Lock()
			defer mu.Unlock()
			if !settled {
				cancelled = true
			} else if remove {
				stale = append(stale, r.Token)
			}
		}()
	}
	wg.Wait()
	return stale, !cancelled
}

// push sends msg to r until FCM accepts it, refuses it for good, deadline
// passes (timed_out), or ctx is cancelled (settled false). remove reports
// that the token is no longer valid. Tokens are never logged.
func (d *dispatcher) push(ctx context.Context, r recipients.Recipient, msg message, deadline time.Time) (remove, settled bool) {
	backoff := 100 * time.Millisecond
	var last *sendError
	// giveUp settles the push as not delivered by its deadline.
	giveUp := func(attrs []any) (bool, bool) {
		result := "timed_out"
		if last != nil && last.serviceLevel {
			result = "service_error"
		}
		d.m.pushes.WithLabelValues(result).Inc()
		if last != nil {
			attrs = append(attrs, slog.String("code", last.code), slog.Any("error", last))
		}
		d.log.Error("push not delivered by its deadline", attrs...)
		return false, true
	}
	for attempt := 1; ; attempt++ {
		attrs := []any{slog.String("alert_id", msg.alertID), slog.String("platform", r.Platform), slog.Int("attempt", attempt)}
		// Also catches a push that waited for a slot past the deadline.
		if time.Until(deadline) < minAttempt {
			return giveUp(attrs)
		}
		attemptEnd := time.Now().Add(stepTimeout)
		if deadline.Before(attemptEnd) {
			attemptEnd = deadline
		}
		sendCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), attemptEnd)
		err := d.sender.send(sendCtx, r, msg)
		cancel()
		if err == nil {
			d.fcmDown.Store(false)
			if !isDryRun(d.sender) {
				d.m.pushes.WithLabelValues("sent").Inc()
			}
			return false, true
		}
		last = asSendError(err)
		d.m.fcmErrors.WithLabelValues(last.code).Inc()
		if last.serviceLevel {
			d.fcmDown.Store(true)
		}
		attrs = append(attrs, slog.String("code", last.code))
		switch {
		case last.removeToken:
			d.m.pushes.WithLabelValues("token_invalid").Inc()
			d.log.Info("push refused: the token is no longer valid; removing it", attrs...)
			return true, true
		case last.code == "THIRD_PARTY_AUTH_ERROR":
			// Every push to this platform fails until the project's APNs or
			// web push credentials are fixed: counted apart, to alert on.
			d.m.pushes.WithLabelValues("platform_auth").Inc()
			d.log.Error("push refused: the Firebase project's APNs or web push credentials are missing or invalid", append(attrs, slog.Any("error", last))...)
			return false, true
		case !last.retryable:
			d.m.pushes.WithLabelValues("failed").Inc()
			d.log.Error("push refused", append(attrs, slog.Any("error", last))...)
			return false, true
		}
		wait := max(backoff, min(last.retryAfter, maxRetryAfter))
		if time.Now().Add(wait + minAttempt).After(deadline) {
			return giveUp(attrs[:3])
		}
		d.log.Warn("push failed; retrying", append(attrs, slog.Any("error", last))...)
		select {
		case <-ctx.Done():
			return false, false
		case <-time.After(wait):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// recordHops stores a's hops before its pushes, so their receipts find
// them. It's tried once, within stepTimeout, and a failure is counted and
// logged but doesn't hold up the pushes: an alert matters more than its
// latency figures, which that alert's receipts then go without.
func (d *dispatcher) recordHops(ctx context.Context, a *pulsesyncv1.Alert) {
	stepCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepTimeout)
	defer cancel()
	if err := d.hops.record(stepCtx, a); err != nil {
		d.m.hopsUnrecorded.Inc()
		d.log.Warn("alert's hops not recorded; pushing anyway", slog.String("alert_id", a.GetAlertId()), slog.Any("error", err))
	}
}

// markHopsPushed notes in alert_hops that alertID's pushes have gone out,
// so a later dispatch keeps this one's dispatched_at. Like recordHops it's
// tried once; if it fails, a later dispatch may take over the row, and the
// receipts of this one's phones would be measured from that.
func (d *dispatcher) markHopsPushed(ctx context.Context, alertID string) {
	stepCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepTimeout)
	defer cancel()
	if err := d.hops.markPushed(stepCtx, alertID); err != nil {
		d.log.Warn("alert's hops not marked pushed", slog.String("alert_id", alertID), slog.Any("error", err))
	}
}

// retry runs fn until it succeeds, with backoff. Each attempt runs without
// ctx, bounded by stepTimeout, so shutdown never abandons a step half way.
// It returns false only if ctx is cancelled first.
func (d *dispatcher) retry(ctx context.Context, step string, fn func(context.Context) error) bool {
	backoff := 100 * time.Millisecond
	for attempt := 1; ; attempt++ {
		stepCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepTimeout)
		err := fn(stepCtx)
		cancel()
		if err == nil {
			return true
		}
		d.m.stepErrors.WithLabelValues(step).Inc()
		d.log.Warn(step+" failed; retrying", slog.Any("error", err), slog.Int("attempt", attempt))
		select {
		case <-ctx.Done():
			return false
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// consumer polls batches of alerts, dispatches each, then commits the
// batch's offsets.
type consumer struct {
	kafka *kgo.Client
	// commits keeps the offsets of failed commits, to commit again (#14).
	commits   *kafkagroup.Commits
	batchSize int
	// batchBudget is how long into a batch a new alert may still be started
	// (the batchBudget constant).
	batchBudget time.Duration
	// key, if set, checks alerts' signatures: only alerts the workers signed
	// are pushed (#39).
	key alertsig.Key
	d   *dispatcher
	m   *metrics
	log *slog.Logger
}

// run consumes until ctx is cancelled. A batch is committed only once every
// alert in it is dispatched; at shutdown, an unfinished batch is left
// uncommitted and delivered again later. A batch that runs past
// batchBudget is cut short: the alerts handled are committed, and the
// partitions rewound to the first one not, which the next poll fetches
// again. A commit that fails is made again with the next one: until it is,
// polls give up after a second, to try again even if no alert comes.
func (c *consumer) run(ctx context.Context) error {
	defer c.kafka.AllowRebalance()
	for {
		pending := c.commits.Pending()
		pollCtx, cancel := ctx, context.CancelFunc(func() {})
		if pending {
			pollCtx, cancel = context.WithTimeout(ctx, time.Second)
		}
		fetches := c.kafka.PollRecords(pollCtx, c.batchSize)
		cancel()
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		var fatal error
		fetches.EachError(func(topic string, partition int32, err error) {
			if pending && errors.Is(err, context.DeadlineExceeded) {
				return // the poll gave up, to retry the commit
			}
			fatal = cmp.Or(fatal, kafkagroup.Fatal(err))
			c.log.Warn("fetch failed", slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
		})
		if fatal != nil {
			return fatal
		}
		records := fetches.Records()
		if len(records) == 0 {
			if pending {
				c.commit(ctx)
			}
			c.kafka.AllowRebalance()
			continue
		}
		n, ok := c.handle(ctx, records)
		if !ok {
			return nil
		}
		// Redelivered alerts are dropped as already dispatched, so a failed
		// commit costs only the lag it shows until it's made.
		c.commit(ctx, records[:n]...)
		if n < len(records) {
			c.kafka.SetOffsets(rewindTo(records[n:]))
			c.m.batchesCut.Inc()
		}
		c.kafka.AllowRebalance()
	}
}

// commit commits rs and any offsets a failed commit left, bounded by
// commitTimeout.
func (c *consumer) commit(ctx context.Context, rs ...*kgo.Record) {
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	dropped, err := c.commits.Commit(commitCtx, c.kafka, rs...)
	if err != nil || len(dropped) > 0 {
		c.m.commitErrors.Inc()
	}
	if err != nil {
		c.log.Warn("commit offsets failed; retrying", slog.Any("error", err))
	}
	if len(dropped) > 0 {
		c.log.Error("offset commits that can't succeed given up; those partitions' lag stays until a later commit", slog.Any("partitions", dropped))
	}
}

// handle dispatches the batch's alerts in order, once each: a batch can hold
// the same alert twice when the workers republished it. It returns how many
// records it got through, all of them unless the batch ran past its budget,
// and false if ctx is cancelled first.
//
// An alert started is finished, so shutdown may take up to a dispatch (see
// stop_grace_period in infra/docker-compose.yml).
func (c *consumer) handle(ctx context.Context, records []*kgo.Record) (handled int, ok bool) {
	start := time.Now()
	seen := make(map[string]bool, len(records))
	for i, r := range records {
		// At shutdown, stop between alerts: the rest of the batch is left
		// uncommitted and delivered again.
		if ctx.Err() != nil {
			return i, false
		}
		// Past the budget, leave the rest for the next poll (see run).
		if i > 0 && time.Since(start) > c.batchBudget {
			return i, true
		}
		c.m.consumed.Inc()
		var a pulsesyncv1.Alert
		if err := proto.Unmarshal(r.Value, &a); err != nil {
			c.m.invalid.Inc()
			continue
		}
		if c.key != nil && !c.key.Verify(&a) {
			c.m.badSignature.Inc()
			continue
		}
		if !valid(&a) {
			c.m.invalid.Inc()
			continue
		}
		if seen[a.GetAlertId()] {
			c.m.duplicates.Inc()
			continue
		}
		seen[a.GetAlertId()] = true
		if !c.d.dispatch(ctx, &a) {
			return i, false
		}
	}
	return len(records), true
}

// rewindTo returns the offsets to resume each partition of records at: its
// first record there. Records of a partition come in offset order.
func rewindTo(records []*kgo.Record) map[string]map[int32]kgo.EpochOffset {
	to := map[string]map[int32]kgo.EpochOffset{}
	for _, r := range records {
		if to[r.Topic] == nil {
			to[r.Topic] = map[int32]kgo.EpochOffset{}
		}
		if _, ok := to[r.Topic][r.Partition]; !ok {
			to[r.Topic][r.Partition] = kgo.EpochOffset{Epoch: r.LeaderEpoch, Offset: r.Offset}
		}
	}
	return to
}

// alertIDPattern is the workers' alert IDs: 16 bytes of HMAC, in hex.
var alertIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// valid reports whether a looks like an alert the workers published: one
// that can be dispatched, deduplicated by its ID, labelled by severity and
// aged by its detected_at, which the workers always set (#119): without
// one, an alert would never be too old to push, however often it's read
// again.
// Anything else on the topic is skipped, rather than pushed, kept in Redis
// or added to the metrics as is.
func valid(a *pulsesyncv1.Alert) bool {
	switch a.GetSeverity() {
	case pulsesyncv1.Severity_SEVERITY_WARNING, pulsesyncv1.Severity_SEVERITY_CRITICAL:
	default:
		return false
	}
	return alertIDPattern.MatchString(a.GetAlertId()) && a.GetPatientId() != "" && len(a.GetPatientId()) <= 128 &&
		a.GetHops().GetDetectedAt().IsValid()
}

func severityLabel(s pulsesyncv1.Severity) string {
	return strings.ToLower(strings.TrimPrefix(s.String(), "SEVERITY_"))
}

// redisLogger sends go-redis's log lines to the service's logger.
type redisLogger struct{ log *slog.Logger }

func (l redisLogger) Printf(ctx context.Context, format string, v ...any) {
	l.log.WarnContext(ctx, "redis: "+fmt.Sprintf(format, v...))
}
