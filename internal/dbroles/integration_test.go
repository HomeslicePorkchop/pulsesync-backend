package dbroles

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/stacktest"
)

// insufficientPrivilege is PostgreSQL's code for "permission denied".
const insufficientPrivilege = "42501"

type stack struct {
	env map[string]string
}

func (s stack) setting(key string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return s.env[key]
}

func integrationStack(t *testing.T) stack {
	t.Helper()
	envFile := os.Getenv("INGEST_TEST_ENV_FILE")
	if envFile == "" {
		t.Skip("INGEST_TEST_ENV_FILE isn't set: these tests need the stack from `make up`; run `make test-integration`")
	}
	stacktest.RequirePostgresCA(t)
	return stack{env: stacktest.ReadEnvFile(t, envFile)}
}

// connect logs in as user with the password in the setting envKey.
func (s stack) connect(t *testing.T, user, envKey string) *pgx.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, stacktest.PostgresDSN(s.env, user, s.setting(envKey), s.setting("POSTGRES_DB")))
	if err != nil {
		t.Fatalf("connect as %s: %v", user, err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

// try runs sql in a transaction that's rolled back, so nothing it writes is
// kept, and returns its error.
func try(t *testing.T, conn *pgx.Conn, sql string) error {
	t.Helper()
	tx, err := conn.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(t.Context(), sql)
	return err
}

// TestIntegrationServiceUsersHaveOnlyTheirPrivileges logs in as each
// service's user and checks it isn't a superuser, came in over TLS, can run
// a statement its service runs, and is refused ones it doesn't need (#167).
// The services' own integration tests run their queries as these users too.
func TestIntegrationServiceUsersHaveOnlyTheirPrivileges(t *testing.T) {
	s := integrationStack(t)
	for _, tt := range []struct {
		user, envKey string
		allowed      []string
		refused      []string
	}{
		{
			user: "pulsesync_ingest", envKey: "POSTGRES_INGEST_PASSWORD",
			allowed: []string{`SELECT id, patient_id FROM devices LIMIT 1`},
			refused: []string{
				`SELECT created_at FROM devices LIMIT 1`,
				`SELECT * FROM staff LIMIT 1`,
				`SELECT * FROM telemetry LIMIT 1`,
				`INSERT INTO devices (id) VALUES ('dbroles-test')`,
			},
		},
		{
			user: "pulsesync_persist", envKey: "POSTGRES_PERSIST_PASSWORD",
			allowed: []string{
				`INSERT INTO telemetry (sent_at, ingested_at, device_id, patient_id, seq)
				VALUES (now(), now(), 'dbroles-test', 'dbroles-test', 0) ON CONFLICT (device_id, seq, sent_at) DO NOTHING`,
				// A time no chunk covers yet, so the insert creates one.
				`INSERT INTO telemetry (sent_at, ingested_at, device_id, patient_id, seq)
				VALUES (now() + interval '400 days', now(), 'dbroles-test', 'dbroles-test', 0) ON CONFLICT (device_id, seq, sent_at) DO NOTHING`,
				`INSERT INTO alerts (alert_id, patient_id, metric, severity, value, threshold, window_seconds, sent_at, detected_at)
				VALUES (md5('dbroles-test'), 'dbroles-test', 'SPO2', 'CRITICAL', 80, 90, 0, now(), now()) ON CONFLICT (alert_id, sent_at) DO NOTHING`,
			},
			refused: []string{
				`SELECT * FROM telemetry LIMIT 1`,
				`SELECT heart_rate_bpm FROM telemetry LIMIT 1`,
				`SELECT value FROM alerts LIMIT 1`,
				`DELETE FROM telemetry WHERE device_id = 'dbroles-test'`,
				`SELECT * FROM staff LIMIT 1`,
			},
		},
		{
			user: "pulsesync_workers", envKey: "POSTGRES_WORKERS_PASSWORD",
			allowed: []string{`SELECT * FROM thresholds LIMIT 1`, `SELECT id, ward FROM patients LIMIT 1`, `LISTEN thresholds_changed`},
			refused: []string{
				`SELECT display_name FROM patients LIMIT 1`,
				`UPDATE thresholds SET updated_at = now() WHERE false`,
				`SELECT * FROM fcm_tokens LIMIT 1`,
			},
		},
		{
			user: "pulsesync_alerts", envKey: "POSTGRES_ALERTS_PASSWORD",
			allowed: []string{
				`UPDATE alert_hops SET pushed = true WHERE alert_id = 'dbroles-test'`,
				`SELECT token FROM fcm_tokens LIMIT 1`,
				`SELECT ward FROM patients WHERE id = 'dbroles-test'`,
			},
			refused: []string{
				`SELECT display_name FROM patients LIMIT 1`,
				`SELECT * FROM staff LIMIT 1`,
				`INSERT INTO fcm_tokens (token, user_id, platform) VALUES ('dbroles-test', 'dbroles-test', 'WEB')`,
				`DELETE FROM patients WHERE false`,
			},
		},
		{
			user: "pulsesync_api", envKey: "POSTGRES_API_PASSWORD",
			allowed: []string{
				`SELECT 1 FROM staff WHERE uid = 'dbroles-test' FOR NO KEY UPDATE`,
				`SELECT * FROM telemetry LIMIT 1`,
				// Older chunks, compressed ones included once there are any.
				`SELECT count(*) FROM telemetry WHERE sent_at < now() - interval '2 days'`,
			},
			refused: []string{
				`SELECT nextval('thresholds_id_seq')`,
				`DELETE FROM telemetry WHERE false`,
				`UPDATE patients SET ward = NULL WHERE false`,
				`UPDATE staff SET role = 'clinician' WHERE false`,
				`INSERT INTO staff (uid, email, role) VALUES ('dbroles-test', 'x', 'clinician')`,
			},
		},
	} {
		t.Run(tt.user, func(t *testing.T) {
			conn := s.connect(t, tt.user, tt.envKey)
			var super string
			var ssl bool
			if err := conn.QueryRow(t.Context(), `SELECT current_setting('is_superuser'), ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()`).Scan(&super, &ssl); err != nil {
				t.Fatal(err)
			}
			if super != "off" || !ssl {
				t.Errorf("%s: superuser %s, TLS %t; want off, true", tt.user, super, ssl)
			}
			for _, sql := range tt.allowed {
				if err := try(t, conn, sql); err != nil {
					t.Errorf("%s can't run %q: %v", tt.user, sql, err)
				}
			}
			// Every user is refused DDL: none owns anything or may create.
			for _, sql := range append(tt.refused, `CREATE TABLE dbroles_test (x int)`, `ALTER TABLE devices ADD COLUMN dbroles_test int`) {
				var pgErr *pgconn.PgError
				if err := try(t, conn, sql); !errors.As(err, &pgErr) || pgErr.Code != insufficientPrivilege && !strings.HasPrefix(pgErr.Message, "must be owner") {
					t.Errorf("%s ran %q: got %v, want permission denied", tt.user, sql, err)
				}
			}
		})
	}
}

// TestIntegrationConnectionsWithoutTLSAreRefused checks the nodes refuse a
// login over the network without TLS, even with the right password (#167).
func TestIntegrationConnectionsWithoutTLSAreRefused(t *testing.T) {
	s := integrationStack(t)
	dsn, err := url.Parse(stacktest.PostgresDSN(s.env, s.setting("POSTGRES_USER"), s.setting("POSTGRES_PASSWORD"), s.setting("POSTGRES_DB")))
	if err != nil {
		t.Fatal("parse the DSN")
	}
	q := dsn.Query()
	q.Set("sslmode", "disable")
	q.Del("sslrootcert")
	q.Del("target_session_attrs")
	dsn.RawQuery = q.Encode()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn.String())
	if err == nil {
		_ = conn.Close(context.Background())
		t.Fatal("logged in as the superuser without TLS")
	}
	if !strings.Contains(err.Error(), "no encryption") {
		t.Errorf("connecting without TLS failed with %v, want a pg_hba refusal for no encryption", err)
	}
}

// TestIntegrationPersistReadsNoVitalsInChunks checks persist's column-only
// privileges reach the hypertable's chunks, where the rows are, including
// one created for the insert (#167): as persist, insert a frame for a time
// no chunk covers, then try to read a vital from that chunk directly.
func TestIntegrationPersistReadsNoVitalsInChunks(t *testing.T) {
	s := integrationStack(t)
	conn := s.connect(t, s.setting("POSTGRES_USER"), "POSTGRES_PASSWORD")
	tx, err := conn.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	exec := func(sql string) error {
		_, err := tx.Exec(t.Context(), sql)
		return err
	}
	if err := exec(`SET LOCAL ROLE pulsesync_persist`); err != nil {
		t.Fatal(err)
	}
	if err := exec(`INSERT INTO telemetry (sent_at, ingested_at, device_id, patient_id, seq, heart_rate_bpm)
		VALUES (now() + interval '400 days', now(), 'dbroles-test', 'dbroles-test', 0, 72)`); err != nil {
		t.Fatalf("persist's insert: %v", err)
	}
	if err := exec(`RESET ROLE`); err != nil {
		t.Fatal(err)
	}
	var chunk string
	if err := tx.QueryRow(t.Context(), `SELECT c::text FROM show_chunks('telemetry', newer_than => now() + interval '399 days') c LIMIT 1`).Scan(&chunk); err != nil {
		t.Fatalf("the new chunk: %v", err)
	}
	if err := exec(`SET LOCAL ROLE pulsesync_persist`); err != nil {
		t.Fatal(err)
	}
	if err := exec(`SAVEPOINT read`); err != nil {
		t.Fatal(err)
	}
	var pgErr *pgconn.PgError
	if err := exec(`SELECT heart_rate_bpm FROM ` + chunk); !errors.As(err, &pgErr) || pgErr.Code != insufficientPrivilege {
		t.Errorf("persist read a vital from chunk %s: got %v, want permission denied", chunk, err)
	}
}

// TestIntegrationReplicationUsesTLS checks the standby streams from the
// primary over TLS (#167).
func TestIntegrationReplicationUsesTLS(t *testing.T) {
	s := integrationStack(t)
	conn := s.connect(t, s.setting("POSTGRES_USER"), "POSTGRES_PASSWORD")
	var streams, plain int
	if err := conn.QueryRow(t.Context(), `SELECT count(*), count(*) FILTER (WHERE NOT s.ssl)
		FROM pg_stat_replication r JOIN pg_stat_ssl s USING (pid)`).Scan(&streams, &plain); err != nil {
		t.Fatal(err)
	}
	if streams == 0 {
		t.Fatal("no standby is streaming from the primary; run `make up` with both TimescaleDB nodes")
	}
	if plain > 0 {
		t.Errorf("%d of %d replication connections don't use TLS", plain, streams)
	}
}
