package alerts

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pulsesyncv1 "github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkaauth/kafkaauthtest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/kafkagroup"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/recipients"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/redisconn/redisconntest"
	"github.com/HomeslicePorkchop/pulsesync-backend/internal/stacktest"
)

// The integration tests run the alert service's consumer in-process against
// the stack from `make up` (real Kafka, Redis and TimescaleDB), with a fake
// FCM server. Run them with `make test-integration`; they're skipped
// otherwise.
type stack struct {
	brokers []string
	// auth connects to Kafka as the integration tests' user.
	auth  []kgo.Opt
	topic string
	kafka *kgo.Client
	adm   *kadm.Client
	rdb   *redis.Client
	db    *pgxpool.Pool
	// svcDB logs in as the alerts service's own user, with only its
	// privileges (#167), for the service's code the tests run, so a grant
	// missing from infra/timescaledb/db-init.sh fails them; db is the
	// superuser's, for the tests' own fixtures and checks.
	svcDB *pgxpool.Pool
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	return integrationStackOn(t, "")
}

// integrationStackOn is integrationStack on topic, which must exist, or on
// a new topic if it's "".
func integrationStackOn(t *testing.T, topic string) stack {
	t.Helper()
	brokers, redisAddr, envFile := os.Getenv("KAFKA_TEST_BROKERS"), os.Getenv("WORKERS_TEST_REDIS_ADDR"), os.Getenv("INGEST_TEST_ENV_FILE")
	for name, v := range map[string]string{"KAFKA_TEST_BROKERS": brokers, "WORKERS_TEST_REDIS_ADDR": redisAddr, "INGEST_TEST_ENV_FILE": envFile} {
		if v == "" {
			t.Skipf("%s isn't set: these tests need the stack from `make up`; run `make test-integration`", name)
		}
	}
	env := stacktest.ReadEnvFile(t, envFile)
	setting := func(k, def string) string {
		if v := os.Getenv(k); v != "" {
			return v
		}
		if v := env[k]; v != "" {
			return v
		}
		return def
	}
	rdb := redisconntest.Primary(t, redisAddr, setting("REDIS_PASSWORD", ""))
	stacktest.RequirePostgresCA(t)
	// Never printed: it carries the password.
	dsn := stacktest.PostgresDSN(env, setting("POSTGRES_USER", ""), setting("POSTGRES_PASSWORD", ""), setting("POSTGRES_DB", ""))
	db, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal("connect to TimescaleDB failed")
	}
	t.Cleanup(db.Close)
	svcDB, err := pgxpool.New(t.Context(), stacktest.ServicePoolDSN(env, "pulsesync_alerts", setting("POSTGRES_ALERTS_PASSWORD", ""), setting("POSTGRES_DB", "")))
	if err != nil {
		t.Fatal("connect to TimescaleDB as pulsesync_alerts failed")
	}
	t.Cleanup(svcDB.Close)
	// The tests use a topic of their own, so the alerts container (started
	// by `make up`) and other packages' tests never see their alerts, and
	// they never see anyone else's.
	create := topic == ""
	if create {
		topic = fmt.Sprintf("it-alerts-%08x", rand.Uint32()) //nolint:gosec // not security-sensitive
	}
	auth := kafkaauthtest.Tests(t, env)
	kafka, err := kgo.NewClient(append(auth, kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.DefaultProduceTopic(topic))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kafka.Close)
	adm := kadm.NewClient(kafka)
	if create {
		// -1: the brokers' default of 3 replicas, which their min.insync.replicas
		// of 2 needs for acks=all writes (#137).
		if _, err := adm.CreateTopic(t.Context(), 1, -1, nil, topic); err != nil {
			t.Fatalf("create topic %s: %v", topic, err)
		}
		t.Cleanup(func() { _, _ = adm.DeleteTopics(context.Background(), topic) })
	}
	return stack{brokers: strings.Split(brokers, ","), auth: auth, topic: topic, kafka: kafka, adm: adm, rdb: rdb, db: db, svcDB: svcDB}
}

// exec runs SQL the test needs, failing on error.
func (s stack) exec(t *testing.T, sql string, args ...any) {
	t.Helper()
	if _, err := s.db.Exec(t.Context(), sql, args...); err != nil {
		t.Fatal(err)
	}
}

// fakeFCM records the pushes it's sent, by token, and answers UNREGISTERED
// for the tokens in gone.
type fakeFCM struct {
	mu     sync.Mutex
	pushes map[string][]map[string]string // token → data payloads
	gone   map[string]bool
}

func (f *fakeFCM) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Message struct {
			Token string            `json:"token"`
			Data  map[string]string `json:"data"`
		} `json:"message"`
	}
	b, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(b, &body)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.gone[body.Message.Token] {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"error": {"status": "NOT_FOUND", "details": [{"@type": "type.googleapis.com/google.firebase.fcm.v1.FcmError", "errorCode": "UNREGISTERED"}]}}`)
		return
	}
	f.pushes[body.Message.Token] = append(f.pushes[body.Message.Token], body.Message.Data)
	_, _ = io.WriteString(w, `{"name": "projects/p/messages/1"}`)
}

func (f *fakeFCM) count(token string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.pushes[token])
}

// TestIntegrationAlertsAreDispatchedOnce checks the alert service end to end
// (#10): an alert on the topic is pushed to its followers' tokens with every
// hop timestamp, once however often it's delivered; a token FCM says is
// unregistered is removed; another patient's alert reaches nobody here. Its
// hops are recorded once, with the dispatched_at the push carried (#11).
func TestIntegrationAlertsAreDispatchedOnce(t *testing.T) {
	s := integrationStack(t)
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	patient, ward, staff := fmt.Sprintf("it-alerts-pat-%08x", n), fmt.Sprintf("it-alerts-ward-%08x", n), fmt.Sprintf("it-alerts-staff-%08x", n)
	tokOK, tokGone := fmt.Sprintf("it-alerts-tok-ok-%08x", n), fmt.Sprintf("it-alerts-tok-gone-%08x", n)
	s.exec(t, `INSERT INTO patients (id, display_name, ward) VALUES ($1, 'Integration test', $2)`, patient, ward)
	s.exec(t, `INSERT INTO staff (uid, email, role) VALUES ($1, 'it@example.com', 'viewer')`, staff)
	s.exec(t, `INSERT INTO fcm_tokens (token, user_id, platform) VALUES ($1, $3, 'ANDROID'), ($2, $3, 'WEB')`, tokOK, tokGone, staff)
	s.exec(t, `INSERT INTO follows (user_id, patient_id) VALUES ($1, $2)`, staff, patient)
	// IDs in the workers' format (32 hex digits), or they're skipped.
	alertID, otherID := fmt.Sprintf("%032x", rand.Uint64()), fmt.Sprintf("%032x", rand.Uint64()) //nolint:gosec // not security-sensitive
	dedupe := redisDedupe{rdb: s.rdb, prefix: fmt.Sprintf("it-alerts-%08x-dispatched:", n), ttl: time.Minute}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, `DELETE FROM staff WHERE uid = $1`, staff) // its tokens and follows go too
		_, _ = s.db.Exec(ctx, `DELETE FROM patients WHERE id = $1`, patient)
		_ = s.rdb.Del(ctx, dedupe.key(alertID), dedupe.key(otherID)).Err()
		_, _ = s.db.Exec(ctx, `DELETE FROM alert_hops WHERE alert_id = ANY($1)`, []string{alertID, otherID})
	})

	fcm := &fakeFCM{pushes: map[string][]map[string]string{}, gone: map[string]bool{tokGone: true}}
	srv := httptest.NewServer(fcm)
	t.Cleanup(srv.Close)

	now := time.Now()
	alert := func(id, patient string) *kgo.Record {
		a := &pulsesyncv1.Alert{
			AlertId: id, PatientId: patient, Metric: pulsesyncv1.Metric_METRIC_SPO2, Value: 84, Threshold: 90,
			Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL,
			Hops: &pulsesyncv1.HopTimestamps{
				SentAt: timestamppb.New(now), IngestedAt: timestamppb.New(now), ConsumedAt: timestamppb.New(now), DetectedAt: timestamppb.New(now),
			},
		}
		b, err := proto.Marshal(a)
		if err != nil {
			t.Fatal(err)
		}
		return &kgo.Record{Key: []byte(patient), Value: b}
	}
	// The same alert twice (a republish), and another patient's.
	produce := func(records ...*kgo.Record) {
		t.Helper()
		if err := s.kafka.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	produce(alert(alertID, patient), alert(alertID, patient), alert(otherID, "it-alerts-nobody"))

	m := s.runConsumer(t, fmt.Sprintf("it-alerts-group-%08x", n), dedupe, srv.URL, batchBudget)

	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitFor("the push to the follower's token", func() bool { return fcm.count(tokOK) > 0 })
	waitFor("the unregistered token's removal", func() bool {
		var left int
		_ = s.db.QueryRow(t.Context(), `SELECT count(*) FROM fcm_tokens WHERE token = $1`, tokGone).Scan(&left)
		return left == 0
	})
	// Delivered again later, as after a restart before the commit.
	produce(alert(alertID, patient))
	// Dropped, not pushed: once in the first batch, once on redelivery.
	waitFor("the redelivery to be dropped", func() bool { return testutil.ToFloat64(m.duplicates) >= 2 })

	fcm.mu.Lock()
	defer fcm.mu.Unlock()
	pushes := fcm.pushes[tokOK]
	if len(pushes) != 1 {
		t.Fatalf("the follower's token got %d pushes, want 1 for an alert delivered three times", len(pushes))
	}
	data := pushes[0]
	if data["type"] != "alert" || data["user_id"] != staff {
		t.Errorf("push data = %v, want type alert for user %s", data, staff)
	}
	got := pushedAlert(t, data)
	if got.GetAlertId() != alertID || got.GetSeverity() != pulsesyncv1.Severity_SEVERITY_CRITICAL {
		t.Errorf("pushed alert = %v", got)
	}
	h := got.GetHops()
	for name, ts := range map[string]*timestamppb.Timestamp{
		"sent_at": h.GetSentAt(), "ingested_at": h.GetIngestedAt(), "consumed_at": h.GetConsumedAt(),
		"detected_at": h.GetDetectedAt(), "dispatched_at": h.GetDispatchedAt(),
	} {
		if !ts.IsValid() {
			t.Errorf("the pushed alert has no %s", name)
		}
	}
	if got.GetPatientId() != "" || got.GetValue() != 0 || got.GetThreshold() != 0 {
		t.Errorf("the push carries patient data: %v", got)
	}
	if len(fcm.pushes) != 1 {
		t.Errorf("pushes went to %d tokens, want only the follower's", len(fcm.pushes))
	}

	// One row, from the first dispatch, with every hop the push carried.
	var sent, ingested, consumed, detected, dispatched time.Time
	if err := s.db.QueryRow(t.Context(), `SELECT sent_at, ingested_at, consumed_at, detected_at, dispatched_at
		FROM alert_hops WHERE alert_id = $1`, alertID).Scan(&sent, &ingested, &consumed, &detected, &dispatched); err != nil {
		t.Fatalf("the alert's hops: %v", err)
	}
	for name, at := range map[string]time.Time{"sent_at": sent, "ingested_at": ingested, "consumed_at": consumed, "detected_at": detected} {
		if !at.Equal(now.Truncate(time.Microsecond)) {
			t.Errorf("stored %s = %v, want %v", name, at, now)
		}
	}
	if !dispatched.Equal(h.GetDispatchedAt().AsTime().Truncate(time.Microsecond)) {
		t.Errorf("stored dispatched_at = %v, want the pushed %v", dispatched, h.GetDispatchedAt().AsTime())
	}
	// Recorded even with nobody to push to, so its timeline still reads back.
	var others int
	_ = s.db.QueryRow(t.Context(), `SELECT count(*) FROM alert_hops WHERE alert_id = $1`, otherID).Scan(&others)
	if others != 1 {
		t.Errorf("the other patient's alert has %d hop rows, want 1", others)
	}
}

// runConsumer runs the alert service's consumer on the test topic in group
// until the test ends, pushing to the fake FCM at fcmURL, and returns its
// metrics.
func (s stack) runConsumer(t *testing.T, group string, dedupe redisDedupe, fcmURL string, budget time.Duration) *metrics {
	t.Helper()
	commits := &kafkagroup.Commits{}
	kafka, err := newKafkaClient(s.brokers, group, s.topic, commits, func() {}, s.auth...)
	if err != nil {
		t.Fatal(err)
	}
	m := newMetrics()
	c := &consumer{
		kafka: kafka, commits: commits, batchSize: 100, batchBudget: budget, m: m, log: slog.New(slog.DiscardHandler),
		d: &dispatcher{
			dedupe:     dedupe,
			recipients: recipients.New(s.svcDB),
			hops:       pgHops{pool: s.svcDB},
			sender:     &fcmClient{http: http.DefaultClient, endpoint: fcmURL, project: "it-project"},
			fcmDown:    &atomic.Bool{}, pushDeadline: pushDeadline,
			maxAge: Config{AlertRenotify: 5 * time.Minute}.MaxAlertAge(),
			now:    time.Now, m: m, log: slog.New(slog.DiscardHandler),
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("consumer: %v", err)
		}
		kafka.Close()
		_, _ = s.adm.DeleteGroup(context.Background(), group)
	})
	return m
}

// killedOwnerEnv, "<topic> <group> <FCM URL> <dedupe prefix>", is set for
// TestIntegrationKilledOwnerChild by TestIntegrationKilledOwnersAlertIsPushed.
const killedOwnerEnv = "ALERTS_IT_KILLED_OWNER"

// TestIntegrationKilledOwnersAlertIsPushed checks an alert an instance took
// on a partition its group has never committed, then was killed (SIGKILL)
// before committing, is pushed by the instance that takes the partition over
// (#119); and that the consumer lag counts it until then. The first instance
// runs in a child process, so it can be killed; its pushes hang, so it never
// gets to its commit.
func TestIntegrationKilledOwnersAlertIsPushed(t *testing.T) {
	s := integrationStack(t)
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	patient, staff, tok := fmt.Sprintf("it-alerts-pat-%08x", n), fmt.Sprintf("it-alerts-staff-%08x", n), fmt.Sprintf("it-alerts-tok-%08x", n)
	s.exec(t, `INSERT INTO patients (id, display_name) VALUES ($1, 'Integration test')`, patient)
	s.exec(t, `INSERT INTO staff (uid, email, role) VALUES ($1, 'it@example.com', 'viewer')`, staff)
	s.exec(t, `INSERT INTO fcm_tokens (token, user_id, platform) VALUES ($1, $2, 'ANDROID')`, tok, staff)
	s.exec(t, `INSERT INTO follows (user_id, patient_id) VALUES ($1, $2)`, staff, patient)
	alertID := fmt.Sprintf("%032x", rand.Uint64()) //nolint:gosec // not security-sensitive
	group, prefix := fmt.Sprintf("it-alerts-group-%08x", n), fmt.Sprintf("it-alerts-%08x-dispatched:", n)
	dedupe := redisDedupe{rdb: s.rdb, prefix: prefix, ttl: time.Minute}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, `DELETE FROM staff WHERE uid = $1`, staff)
		_, _ = s.db.Exec(ctx, `DELETE FROM patients WHERE id = $1`, patient)
		_ = s.rdb.Del(ctx, dedupe.key(alertID)).Err()
		_, _ = s.db.Exec(ctx, `DELETE FROM alert_hops WHERE alert_id = $1`, alertID)
	})
	// The first instance's FCM: a push hangs until the instance is gone.
	taken := make(chan struct{}, 1)
	hang := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		// Read first: the server notices the client gone, cancelling the
		// request's context, only once the body has been read.
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case taken <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	}))
	t.Cleanup(hang.Close)
	// It stops by itself after 2 minutes, or once its stdin closes, so it
	// doesn't stay in the group if this process dies without killing it.
	owner := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestIntegrationKilledOwnerChild$", "-test.count=1", "-test.timeout=2m") //nolint:gosec // the test binary itself
	owner.Env = append(os.Environ(), fmt.Sprintf("%s=%s %s %s %s", killedOwnerEnv, s.topic, group, hang.URL, prefix))
	if _, err := owner.StdinPipe(); err != nil {
		t.Fatal(err)
	}
	owner.Stdout, owner.Stderr = os.Stderr, os.Stderr
	if err := owner.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Process.Kill(); _ = owner.Wait() })
	waitFor := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	// The alert is produced once the first instance owns the partition, so
	// it takes the alert wherever a never-committed partition starts, and
	// only the next instance's start decides whether it's pushed.
	waitFor("the first instance to own the partition", func() bool {
		gs, err := s.adm.DescribeGroups(t.Context(), group)
		if err != nil {
			return false
		}
		g, ok := gs[group]
		return ok && g.State == "Stable" && g.AssignedPartitions().Lookup(s.topic, 0)
	})
	time.Sleep(time.Second) // for it to look up where to start
	b, err := proto.Marshal(&pulsesyncv1.Alert{
		AlertId: alertID, PatientId: patient, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL,
		Hops: &pulsesyncv1.HopTimestamps{DetectedAt: timestamppb.Now()},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Key: []byte(patient), Value: b}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-taken:
	case <-time.After(30 * time.Second):
		t.Fatal("the first instance never pushed the alert")
	}
	// SIGKILL: no revoke, commit or leaving the group.
	if err := owner.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = owner.Wait()
	offsets, err := s.adm.FetchOffsets(t.Context(), group)
	if err != nil {
		t.Fatal(err)
	}
	if o, ok := offsets.Lookup(s.topic, 0); ok && o.At >= 0 {
		t.Fatalf("the killed instance committed offset %d; the test needs the partition never committed", o.At)
	}

	// The next instance's FCM: its first push waits until the lag shows the
	// alert.
	fcm := &fakeFCM{pushes: map[string][]map[string]string{}, gone: map[string]bool{}}
	held, release := make(chan struct{}, 1), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Read first, as above, then hand fakeFCM the body read.
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		select {
		case held <- struct{}{}:
		default:
		}
		select {
		case <-release:
		case <-r.Context().Done(): // the test failed before releasing it
			return
		}
		fcm.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	var lag atomic.Int64
	lag.Store(-1)
	lagCtx, stopLag := context.WithCancel(t.Context())
	t.Cleanup(stopLag)
	go kafkagroup.MeasureLag(lagCtx, s.adm, group, time.Second, func(v float64) { lag.Store(int64(v)) }, func() {})
	s.runConsumer(t, group, dedupe, srv.URL, batchBudget)
	waitFor("the next instance to push the alert", func() bool {
		select {
		case <-held:
			return true
		default:
			return false
		}
	})
	waitFor("the consumer lag to count the alert", func() bool { return lag.Load() == 1 })
	close(release)
	waitFor("the push", func() bool { return fcm.count(tok) > 0 })
	waitFor("the consumer lag to clear", func() bool { return lag.Load() == 0 })
	fcm.mu.Lock()
	defer fcm.mu.Unlock()
	if got := pushedAlert(t, fcm.pushes[tok][0]).GetAlertId(); got != alertID {
		t.Errorf("pushed alert %s, want %s", got, alertID)
	}
}

// TestIntegrationKilledOwnerChild is the instance
// TestIntegrationKilledOwnersAlertIsPushed kills: it runs only in the child
// process that test starts, consuming until killed.
func TestIntegrationKilledOwnerChild(t *testing.T) {
	f := strings.Fields(os.Getenv(killedOwnerEnv))
	if len(f) != 4 {
		t.Skip("run by TestIntegrationKilledOwnersAlertIsPushed")
	}
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		os.Exit(1) // the parent is gone
	}()
	s := integrationStackOn(t, f[0])
	s.runConsumer(t, f[1], redisDedupe{rdb: s.rdb, prefix: f[3], ttl: time.Minute}, f[2], batchBudget)
	<-t.Context().Done()
}

// TestIntegrationNewGroupDropsOldAlerts checks a new group, which starts at
// the oldest alert retained (#119), pushes the recent alerts there but drops
// those detected longer ago than the max age, and commits past them.
func TestIntegrationNewGroupDropsOldAlerts(t *testing.T) {
	s := integrationStack(t)
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	patient, staff, tok := fmt.Sprintf("it-alerts-pat-%08x", n), fmt.Sprintf("it-alerts-staff-%08x", n), fmt.Sprintf("it-alerts-tok-%08x", n)
	s.exec(t, `INSERT INTO patients (id, display_name) VALUES ($1, 'Integration test')`, patient)
	s.exec(t, `INSERT INTO staff (uid, email, role) VALUES ($1, 'it@example.com', 'viewer')`, staff)
	s.exec(t, `INSERT INTO fcm_tokens (token, user_id, platform) VALUES ($1, $2, 'ANDROID')`, tok, staff)
	s.exec(t, `INSERT INTO follows (user_id, patient_id) VALUES ($1, $2)`, staff, patient)
	oldID, newID := fmt.Sprintf("%032x", rand.Uint64()), fmt.Sprintf("%032x", rand.Uint64()) //nolint:gosec // not security-sensitive
	dedupe := redisDedupe{rdb: s.rdb, prefix: fmt.Sprintf("it-alerts-%08x-dispatched:", n), ttl: time.Minute}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, `DELETE FROM staff WHERE uid = $1`, staff)
		_, _ = s.db.Exec(ctx, `DELETE FROM patients WHERE id = $1`, patient)
		_ = s.rdb.Del(ctx, dedupe.key(oldID), dedupe.key(newID)).Err()
		_, _ = s.db.Exec(ctx, `DELETE FROM alert_hops WHERE alert_id = ANY($1)`, []string{oldID, newID})
	})
	var records []*kgo.Record
	for id, detected := range map[string]time.Time{oldID: time.Now().Add(-10 * time.Minute), newID: time.Now()} {
		b, err := proto.Marshal(&pulsesyncv1.Alert{
			AlertId: id, PatientId: patient, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL,
			Hops: &pulsesyncv1.HopTimestamps{DetectedAt: timestamppb.New(detected)},
		})
		if err != nil {
			t.Fatal(err)
		}
		records = append(records, &kgo.Record{Key: []byte(patient), Value: b})
	}
	if err := s.kafka.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	fcm := &fakeFCM{pushes: map[string][]map[string]string{}, gone: map[string]bool{}}
	srv := httptest.NewServer(fcm)
	t.Cleanup(srv.Close)
	group := fmt.Sprintf("it-alerts-group-%08x", n)
	m := s.runConsumer(t, group, dedupe, srv.URL, batchBudget)

	ends, err := s.adm.ListEndOffsets(t.Context(), s.topic)
	if err != nil {
		t.Fatal(err)
	}
	end, _ := ends.Lookup(s.topic, 0)
	deadline := time.Now().Add(20 * time.Second)
	for {
		committed, err := s.adm.FetchOffsets(t.Context(), group)
		if err != nil {
			t.Fatal(err)
		}
		if o, ok := committed.Lookup(s.topic, 0); ok && o.At == end.Offset {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the group never committed the end of the topic")
		}
		time.Sleep(50 * time.Millisecond)
	}
	fcm.mu.Lock()
	defer fcm.mu.Unlock()
	if len(fcm.pushes[tok]) != 1 || pushedAlert(t, fcm.pushes[tok][0]).GetAlertId() != newID {
		t.Errorf("%d pushes, want only the recent alert's", len(fcm.pushes[tok]))
	}
	if got := testutil.ToFloat64(m.expired); got != 1 {
		t.Errorf("alerts_expired_total = %v, want 1", got)
	}
}

// TestIntegrationCutBatchesLoseNothing checks a batch cut short at its budget
// commits only what it handled and fetches the rest again: with a budget
// that runs out after every alert, each of several alerts in one batch is
// still pushed once.
func TestIntegrationCutBatchesLoseNothing(t *testing.T) {
	s := integrationStack(t)
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	patient, staff, tok := fmt.Sprintf("it-alerts-pat-%08x", n), fmt.Sprintf("it-alerts-staff-%08x", n), fmt.Sprintf("it-alerts-tok-%08x", n)
	s.exec(t, `INSERT INTO patients (id, display_name) VALUES ($1, 'Integration test')`, patient)
	s.exec(t, `INSERT INTO staff (uid, email, role) VALUES ($1, 'it@example.com', 'viewer')`, staff)
	s.exec(t, `INSERT INTO fcm_tokens (token, user_id, platform) VALUES ($1, $2, 'ANDROID')`, tok, staff)
	s.exec(t, `INSERT INTO follows (user_id, patient_id) VALUES ($1, $2)`, staff, patient)
	dedupe := redisDedupe{rdb: s.rdb, prefix: fmt.Sprintf("it-alerts-%08x-dispatched:", n), ttl: time.Minute}
	ids := make([]string, 4)
	records := make([]*kgo.Record, len(ids))
	for i := range ids {
		ids[i] = fmt.Sprintf("%032x", rand.Uint64()) //nolint:gosec // not security-sensitive
		b, err := proto.Marshal(&pulsesyncv1.Alert{AlertId: ids[i], PatientId: patient, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL,
			Hops: &pulsesyncv1.HopTimestamps{DetectedAt: timestamppb.Now()}})
		if err != nil {
			t.Fatal(err)
		}
		records[i] = &kgo.Record{Key: []byte(patient), Value: b}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, `DELETE FROM staff WHERE uid = $1`, staff)
		_, _ = s.db.Exec(ctx, `DELETE FROM patients WHERE id = $1`, patient)
		for _, id := range ids {
			_ = s.rdb.Del(ctx, dedupe.key(id)).Err()
		}
		_, _ = s.db.Exec(ctx, `DELETE FROM alert_hops WHERE alert_id = ANY($1)`, ids)
	})
	// All four land in one partition before the consumer starts, so its
	// first poll gets them as one batch.
	if err := s.kafka.ProduceSync(t.Context(), records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	fcm := &fakeFCM{pushes: map[string][]map[string]string{}, gone: map[string]bool{}}
	srv := httptest.NewServer(fcm)
	t.Cleanup(srv.Close)
	m := s.runConsumer(t, fmt.Sprintf("it-alerts-group-%08x", n), dedupe, srv.URL, time.Nanosecond)

	deadline := time.Now().Add(20 * time.Second)
	for fcm.count(tok) < len(ids) {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d alerts pushed: a cut batch lost alerts", fcm.count(tok), len(ids))
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(time.Second) // time for a repeat, if one were coming
	fcm.mu.Lock()
	defer fcm.mu.Unlock()
	got := map[string]int{}
	for _, p := range fcm.pushes[tok] {
		got[pushedAlert(t, p).GetAlertId()]++
	}
	for _, id := range ids {
		if got[id] != 1 {
			t.Errorf("alert %s pushed %d times, want 1", id, got[id])
		}
	}
	if cut := testutil.ToFloat64(m.batchesCut); cut < 1 {
		t.Errorf("alerts_batches_cut_total = %v, want the batch cut at least once", cut)
	}
	// Dedupe would hide a cut batch being redelivered: none were dropped as
	// duplicates, and the group committed up to the end of the topic.
	if d := testutil.ToFloat64(m.duplicates); d != 0 {
		t.Errorf("alerts_duplicates_total = %v, want 0: cut batches were delivered again", d)
	}
	group := fmt.Sprintf("it-alerts-group-%08x", n)
	ends, err := s.adm.ListEndOffsets(t.Context(), s.topic)
	if err != nil {
		t.Fatal(err)
	}
	end, _ := ends.Lookup(s.topic, 0)
	for {
		committed, err := s.adm.FetchOffsets(t.Context(), group)
		if err != nil {
			t.Fatal(err)
		}
		if o, ok := committed.Lookup(s.topic, 0); ok && o.At == end.Offset {
			break
		}
		if time.Now().After(deadline) {
			o, _ := committed.Lookup(s.topic, 0)
			t.Fatalf("committed offset %d, want the end %d", o.At, end.Offset)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// pushedAlert decodes a push's alert (base64 Protobuf).
func pushedAlert(t *testing.T, data map[string]string) *pulsesyncv1.Alert {
	t.Helper()
	b, err := base64.StdEncoding.DecodeString(data["alert"])
	if err != nil {
		t.Fatalf("the push's alert isn't base64: %v", err)
	}
	var a pulsesyncv1.Alert
	if err := proto.Unmarshal(b, &a); err != nil {
		t.Fatalf("the push's alert isn't a pulsesync.v1.Alert: %v", err)
	}
	return &a
}

// TestIntegrationRedeliveredAlertHops checks an alert dispatched again (its
// dedupe mark gone) keeps its hops row's dispatched_at once an earlier
// attempt pushed, and takes the new one if that attempt never got to its
// pushes (#11).
func TestIntegrationRedeliveredAlertHops(t *testing.T) {
	s := integrationStack(t)
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	patient, staff, tok := fmt.Sprintf("it-alerts-pat-%08x", n), fmt.Sprintf("it-alerts-staff-%08x", n), fmt.Sprintf("it-alerts-tok-%08x", n)
	s.exec(t, `INSERT INTO patients (id, display_name) VALUES ($1, 'Integration test')`, patient)
	s.exec(t, `INSERT INTO staff (uid, email, role) VALUES ($1, 'it@example.com', 'viewer')`, staff)
	s.exec(t, `INSERT INTO fcm_tokens (token, user_id, platform) VALUES ($1, $2, 'ANDROID')`, tok, staff)
	s.exec(t, `INSERT INTO follows (user_id, patient_id) VALUES ($1, $2)`, staff, patient)
	dedupe := redisDedupe{rdb: s.rdb, prefix: fmt.Sprintf("it-alerts-%08x-dispatched:", n), ttl: time.Minute}
	id := fmt.Sprintf("%032x", rand.Uint64()) //nolint:gosec // not security-sensitive
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = s.db.Exec(ctx, `DELETE FROM staff WHERE uid = $1`, staff)
		_, _ = s.db.Exec(ctx, `DELETE FROM patients WHERE id = $1`, patient)
		_, _ = s.db.Exec(ctx, `DELETE FROM alert_hops WHERE alert_id = $1`, id)
		_ = s.rdb.Del(ctx, dedupe.key(id)).Err()
	})
	b, err := proto.Marshal(&pulsesyncv1.Alert{AlertId: id, PatientId: patient, Severity: pulsesyncv1.Severity_SEVERITY_CRITICAL,
		Hops: &pulsesyncv1.HopTimestamps{DetectedAt: timestamppb.Now()}})
	if err != nil {
		t.Fatal(err)
	}
	fcm := &fakeFCM{pushes: map[string][]map[string]string{}, gone: map[string]bool{}}
	srv := httptest.NewServer(fcm)
	t.Cleanup(srv.Close)
	s.runConsumer(t, fmt.Sprintf("it-alerts-group-%08x", n), dedupe, srv.URL, batchBudget)

	// deliver produces the alert, with its dedupe mark cleared, and returns
	// the dispatched_at of its push number want once the dispatch is done.
	deliver := func(want int) time.Time {
		t.Helper()
		if err := s.rdb.Del(t.Context(), dedupe.key(id)).Err(); err != nil {
			t.Fatal(err)
		}
		if err := s.kafka.ProduceSync(t.Context(), &kgo.Record{Key: []byte(patient), Value: b}).FirstErr(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(20 * time.Second)
		for fcm.count(tok) < want {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for push %d", want)
			}
			time.Sleep(50 * time.Millisecond)
		}
		// The dedupe mark is set after the push. Clearing it for the next
		// delivery before then would leave the next one a duplicate.
		for s.rdb.Exists(t.Context(), dedupe.key(id)).Val() == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for dispatch %d to be marked", want)
			}
			time.Sleep(50 * time.Millisecond)
		}
		fcm.mu.Lock()
		defer fcm.mu.Unlock()
		return pushedAlert(t, fcm.pushes[tok][want-1]).GetHops().GetDispatchedAt().AsTime().Truncate(time.Microsecond)
	}
	stored := func() time.Time {
		t.Helper()
		var rows int
		var at time.Time
		if err := s.db.QueryRow(t.Context(), `SELECT count(*), max(dispatched_at) FROM alert_hops WHERE alert_id = $1`, id).Scan(&rows, &at); err != nil || rows != 1 {
			t.Fatalf("hops rows = %d (%v), want 1", rows, err)
		}
		return at
	}

	first := deliver(1)
	if got := stored(); !got.Equal(first) {
		t.Errorf("dispatched_at = %v, want the first push's %v", got, first)
	}
	// Dispatched again after its pushes went out (the service stopped
	// before marking it): phones got the first push, so the row keeps it.
	if second := deliver(2); !second.After(first) {
		t.Fatalf("the second push's dispatched_at %v isn't after the first's %v", second, first)
	}
	if got := stored(); !got.Equal(first) {
		t.Errorf("dispatched_at = %v after a dispatch that followed a push, want the first %v", got, first)
	}
	// As if an attempt had stopped before pushing: the next takes over.
	s.exec(t, `UPDATE alert_hops SET pushed = false WHERE alert_id = $1`, id)
	third := deliver(3)
	if got := stored(); !got.Equal(third) {
		t.Errorf("dispatched_at = %v after an attempt that never pushed, want the new push's %v", got, third)
	}
}

// TestIntegrationStaleTokensArePurged checks the alert service deletes tokens
// not registered within recipients.StaleAfter, and counts them, while a
// current token stays (#42).
func TestIntegrationStaleTokensArePurged(t *testing.T) {
	s := integrationStack(t)
	n := rand.Uint32() //nolint:gosec // not security-sensitive
	staff, fresh, stale := fmt.Sprintf("it-alerts-staff-%08x", n), fmt.Sprintf("it-alerts-tok-fresh-%08x", n), fmt.Sprintf("it-alerts-tok-stale-%08x", n)
	s.exec(t, `INSERT INTO staff (uid, email, role) VALUES ($1, 'it@example.com', 'viewer')`, staff)
	t.Cleanup(func() { _, _ = s.db.Exec(context.Background(), `DELETE FROM staff WHERE uid = $1`, staff) }) // its tokens go too
	// An hour either side of the cutoff, so clock drift between here and the
	// database doesn't matter.
	now := time.Now()
	s.exec(t, `INSERT INTO fcm_tokens (token, user_id, platform, last_seen_at) VALUES ($1, $3, 'ANDROID', $4), ($2, $3, 'ANDROID', $5)`,
		fresh, stale, staff, now.Add(-recipients.StaleAfter+time.Hour), now.Add(-recipients.StaleAfter-time.Hour))

	m := newMetrics()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		purgeStaleTokens(ctx, recipients.New(s.svcDB), time.Hour, m, slog.New(slog.DiscardHandler))
		close(done)
	}()
	t.Cleanup(func() { cancel(); <-done })

	tokens := func() []string {
		rows, err := s.db.Query(t.Context(), `SELECT token FROM fcm_tokens WHERE user_id = $1 ORDER BY token`, staff)
		if err != nil {
			t.Fatal(err)
		}
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	deadline := time.Now().Add(10 * time.Second)
	for testutil.ToFloat64(m.tokensPurged) < 1 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	// Other tests' stale tokens may be purged too, so at least this one.
	if got := testutil.ToFloat64(m.tokensPurged); got < 1 {
		t.Errorf("alerts_tokens_purged_total = %v, want at least 1", got)
	}
	if got := tokens(); !slices.Equal(got, []string{fresh}) {
		t.Errorf("tokens left = %v, want only the current one %s", got, fresh)
	}
}
