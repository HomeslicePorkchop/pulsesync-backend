package dbroles

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/HomeslicePorkchop/pulsesync-backend/internal/stacktest"
)

// PostgreSQL's codes for "permission denied", and for a connection ended by
// pg_terminate_backend.
const (
	insufficientPrivilege = "42501"
	adminShutdown         = "57P01"
)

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
		// Its limits (#170): connections, and its statement, transaction
		// and idle transaction timeouts.
		connLimit int
		timeout   string
	}{
		{
			user: "pulsesync_ingest", envKey: "POSTGRES_INGEST_PASSWORD", connLimit: 12, timeout: "15s",
			allowed: []string{`SELECT id, patient_id FROM devices LIMIT 1`},
			refused: []string{
				`SELECT created_at FROM devices LIMIT 1`,
				`SELECT * FROM staff LIMIT 1`,
				`SELECT * FROM telemetry LIMIT 1`,
				`INSERT INTO devices (id) VALUES ('dbroles-test')`,
			},
		},
		{
			user: "pulsesync_persist", envKey: "POSTGRES_PERSIST_PASSWORD", connLimit: 15, timeout: "15s",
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
			user: "pulsesync_workers", envKey: "POSTGRES_WORKERS_PASSWORD", connLimit: 12, timeout: "15s",
			allowed: []string{`SELECT * FROM thresholds LIMIT 1`, `SELECT id, ward FROM patients LIMIT 1`, `LISTEN thresholds_changed`},
			refused: []string{
				`SELECT display_name FROM patients LIMIT 1`,
				`UPDATE thresholds SET updated_at = now() WHERE false`,
				`SELECT * FROM fcm_tokens LIMIT 1`,
			},
		},
		{
			user: "pulsesync_alerts", envKey: "POSTGRES_ALERTS_PASSWORD", connLimit: 12, timeout: "10s",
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
			user: "pulsesync_api", envKey: "POSTGRES_API_PASSWORD", connLimit: 30, timeout: "15s",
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
			var connLimit int
			var stmt, xact, idle, check, temp string
			if err := conn.QueryRow(t.Context(), `SELECT rolconnlimit, current_setting('statement_timeout'), current_setting('transaction_timeout'),
				current_setting('idle_in_transaction_session_timeout'), current_setting('client_connection_check_interval'), current_setting('temp_file_limit')
				FROM pg_roles WHERE rolname = current_user`).Scan(&connLimit, &stmt, &xact, &idle, &check, &temp); err != nil {
				t.Fatal(err)
			}
			if connLimit != tt.connLimit || stmt != tt.timeout || xact != tt.timeout || idle != tt.timeout || check != "1s" || temp != "256MB" {
				t.Errorf("%s: connection limit %d, timeouts %s (statement), %s (transaction), %s (idle in transaction), client check %s, temp files %s; want %d, %s, 1s, 256MB",
					tt.user, connLimit, stmt, xact, idle, check, temp, tt.connLimit, tt.timeout)
			}
			for _, sql := range tt.allowed {
				if err := try(t, conn, sql); err != nil {
					t.Errorf("%s can't run %q: %v", tt.user, sql, err)
				}
			}
			// Every user is refused DDL, as none owns anything or may create;
			// and large objects, session-level advisory locks and raising its
			// temporary file limit (#170).
			for _, sql := range append(tt.refused, `CREATE TABLE dbroles_test (x int)`, `ALTER TABLE devices ADD COLUMN dbroles_test int`,
				`SELECT lo_create(0)`, `SELECT lo_creat(-1)`, `SELECT lo_from_bytea(0, '\x00')`, `SELECT lo_import('/etc/hostname')`,
				`SELECT pg_advisory_lock(170)`, `SELECT pg_try_advisory_lock(170)`, `SELECT pg_advisory_lock_shared(1, 70)`,
				`SET temp_file_limit = -1`) {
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

// TestIntegrationConnectionLimitsFit checks the services' users can't hold
// more connections between them than the nodes allow, leaving 20 for the
// superuser and Patroni (#170).
func TestIntegrationConnectionLimitsFit(t *testing.T) {
	s := integrationStack(t)
	conn := s.connect(t, s.setting("POSTGRES_USER"), "POSTGRES_PASSWORD")
	var users, sum, unlimited, available int
	if err := conn.QueryRow(t.Context(), `SELECT count(*), coalesce(sum(rolconnlimit), 0), count(*) FILTER (WHERE rolconnlimit < 0),
		current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int - current_setting('reserved_connections')::int
		FROM pg_roles WHERE rolname LIKE 'pulsesync\_%' AND rolcanlogin AND NOT rolsuper`).Scan(&users, &sum, &unlimited, &available); err != nil {
		t.Fatal(err)
	}
	if users != 5 || unlimited > 0 {
		t.Fatalf("%d service users, %d of them without a connection limit; want 5, 0", users, unlimited)
	}
	if sum+20 > available {
		t.Errorf("the service users may hold %d connections, leaving fewer than 20 of the %d others may use", sum, available)
	}
}

// TestIntegrationOverrunningTransactionsAreEnded checks a service's user
// can't escape its time limit by turning its timeouts off (#170): the
// watchdog job in db-init.sh ends its connection once its statement or
// transaction has run 5 s past its limit, whether it runs one long
// statement, many short ones in a transaction, or a DO block that commits
// as it goes. The cases log in as different users, so they don't take more
// of one user's connections than its limit leaves the tests.
func TestIntegrationOverrunningTransactionsAreEnded(t *testing.T) {
	s := integrationStack(t)
	const margin, every = 5 * time.Second, 10 * time.Second
	untimed := func(t *testing.T, ctx context.Context, conn *pgx.Conn) {
		t.Helper()
		for _, sql := range []string{`SET statement_timeout = 0`, `SET transaction_timeout = 0`, `SET idle_in_transaction_session_timeout = 0`} {
			if _, err := conn.Exec(ctx, sql); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, tt := range []struct {
		name, user, envKey string
		limit              time.Duration
		run                func(t *testing.T, ctx context.Context, conn *pgx.Conn) error
	}{
		{"statement", "pulsesync_alerts", "POSTGRES_ALERTS_PASSWORD", 10 * time.Second, func(t *testing.T, ctx context.Context, conn *pgx.Conn) error {
			untimed(t, ctx, conn)
			_, err := conn.Exec(ctx, `SELECT pg_sleep(120)`)
			return err
		}},
		{"transaction", "pulsesync_ingest", "POSTGRES_INGEST_PASSWORD", 15 * time.Second, func(t *testing.T, ctx context.Context, conn *pgx.Conn) error {
			untimed(t, ctx, conn)
			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for {
				if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
					return err
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(500 * time.Millisecond):
				}
			}
		}},
		{"committing DO block", "pulsesync_workers", "POSTGRES_WORKERS_PASSWORD", 15 * time.Second, func(t *testing.T, ctx context.Context, conn *pgx.Conn) error {
			untimed(t, ctx, conn)
			_, err := conn.Exec(ctx, `DO $$ BEGIN FOR i IN 1..120 LOOP PERFORM pg_sleep(1); COMMIT; END LOOP; END $$`)
			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			conn := s.connect(t, tt.user, tt.envKey)
			ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
			defer cancel()
			start := time.Now()
			err := tt.run(t, ctx, conn)
			took := time.Since(start)
			if ctx.Err() != nil {
				t.Fatalf("still running after %s; want it ended within %s", took.Round(time.Second), tt.limit+margin+every)
			}
			if err == nil {
				t.Fatal("finished without an error")
			}
			// The job ends the backend, so the client sees either the
			// server's notice or a closed connection.
			if pgErr := (*pgconn.PgError)(nil); errors.As(err, &pgErr) && pgErr.Code != adminShutdown {
				t.Errorf("ended with %v, want the connection terminated (%s)", err, adminShutdown)
			}
			if took < tt.limit+margin-time.Second || took > tt.limit+margin+every+10*time.Second {
				t.Errorf("ended after %s, want between %s and %s", took.Round(time.Second), tt.limit+margin, tt.limit+margin+every)
			}
		})
	}
}

// TestIntegrationColumnGrantsHoldOnCompressedChunks checks the column
// privileges (#167) hold on a compressed chunk too (#170): persist can still
// store a frame there (a late one) and can't read its vitals, through the
// hypertable or the chunk, and the API reads them. As the
// superuser, in a transaction that's rolled back: store a frame for a day
// long past, so in a chunk of its own, and compress that chunk.
func TestIntegrationColumnGrantsHoldOnCompressedChunks(t *testing.T) {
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
	const frame = `INSERT INTO telemetry (sent_at, ingested_at, device_id, patient_id, seq, heart_rate_bpm)
		VALUES ('2001-01-01T12:00:00Z', now(), 'dbroles-test', 'dbroles-test', %d, 72) ON CONFLICT (device_id, seq, sent_at) DO NOTHING`
	if err := exec(fmt.Sprintf(frame, 0)); err != nil {
		t.Fatal(err)
	}
	var chunk string
	if err := tx.QueryRow(t.Context(), `SELECT c::text FROM show_chunks('telemetry', newer_than => '2001-01-01'::timestamptz, older_than => '2001-01-02T12:00:00Z'::timestamptz) c`).Scan(&chunk); err != nil {
		t.Fatalf("the frame's chunk: %v", err)
	}
	if err := exec(`SELECT compress_chunk('` + chunk + `')`); err != nil {
		t.Fatalf("compress %s: %v", chunk, err)
	}
	// TimescaleDB 2.32 keeps a compressed chunk's data in the chunk's own
	// table, not in a table of its own as earlier versions did.
	var compressed bool
	if err := tx.QueryRow(t.Context(), `SELECT is_compressed FROM timescaledb_information.chunks
		WHERE format('%I.%I', chunk_schema, chunk_name)::regclass = $1::regclass`, chunk).Scan(&compressed); err != nil || !compressed {
		t.Fatalf("%s compressed: %t, %v; want true", chunk, compressed, err)
	}
	as := func(user string) {
		t.Helper()
		if err := exec(`SET LOCAL ROLE ` + user); err != nil {
			t.Fatal(err)
		}
	}
	// try runs sql in a savepoint, so a refusal doesn't end the
	// transaction.
	try := func(sql string) error {
		t.Helper()
		if err := exec(`SAVEPOINT try`); err != nil {
			t.Fatal(err)
		}
		err := exec(sql)
		if err != nil {
			if rerr := exec(`ROLLBACK TO SAVEPOINT try`); rerr != nil {
				t.Fatal(rerr)
			}
		}
		return err
	}
	as("pulsesync_persist")
	for _, sql := range []string{fmt.Sprintf(frame, 0), fmt.Sprintf(frame, 1)} {
		if err := try(sql); err != nil {
			t.Errorf("persist can't store a frame in compressed chunk %s: %v", chunk, err)
		}
	}
	for _, sql := range []string{
		`SELECT heart_rate_bpm FROM telemetry WHERE sent_at < '2001-01-02'`,
		`SELECT heart_rate_bpm FROM ` + chunk,
		`SELECT * FROM ` + chunk,
	} {
		var pgErr *pgconn.PgError
		if err := try(sql); !errors.As(err, &pgErr) || pgErr.Code != insufficientPrivilege {
			t.Errorf("persist ran %q on a compressed chunk: got %v, want permission denied", sql, err)
		}
	}
	as("pulsesync_api")
	var n int
	if err := tx.QueryRow(t.Context(), `SELECT count(*) FROM telemetry WHERE device_id = 'dbroles-test' AND sent_at < '2001-01-02' AND heart_rate_bpm = 72`).Scan(&n); err != nil {
		t.Errorf("the API can't read a compressed chunk's vitals: %v", err)
	} else if n != 2 {
		t.Errorf("the API reads %d of the 2 frames in the compressed chunk", n)
	}
}
