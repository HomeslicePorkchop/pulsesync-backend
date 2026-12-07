#!/bin/sh
# Sets each service's own TimescaleDB user, its password and its privileges
# (#167), on the primary, then exits. Run by `make up` after migrate, as the
# grants name the tables. Safe to re-run: passwords changed in infra/.env are
# set again, and each user's privileges are first revoked, then granted
# again, so this file is the whole list, as kafka-init's is for Kafka's ACLs.
# Also sets what each user may consume (#170). A migration that adds a
# table a service uses needs a line here too. The
# reset covers only the tables and sequences in schema public, and these five
# users: a grant made by hand on anything else, or a user dropped from this
# list, stays until removed by hand.
#
# Each user can log in (over TLS: pg_hba.conf has no other way in from the
# network) and use only the tables its queries need. None owns anything, so
# none can change the schema or grant to others; only the superuser
# (POSTGRES_USER), which migrate, this script and the psql targets use, can.
#
# The passwords stay in the environment: psql reads them into variables with
# \getenv, never from its command line, which any user on the host could
# read (ps), and :'name' quotes them. Each ALTER ROLE sends one over TLS, which
# the server stores only as a SCRAM hash. This session logs no statement
# text, not even with an error (the error's message itself is still logged),
# so no password reaches the node's log.
set -eu
export PGUSER="$POSTGRES_USER" PGDATABASE="$POSTGRES_DB" PGPASSWORD="$POSTGRES_PASSWORD"
exec psql -v ON_ERROR_STOP=1 -q \
	"host=timescaledb-1.pulsesync.internal,timescaledb-2.pulsesync.internal port=5432,5433 sslmode=verify-full sslrootcert=/etc/pg-tls/ca.pem target_session_attrs=read-write connect_timeout=5" <<'EOF'
SET log_statement = 'none';
SET log_min_error_statement = 'panic';
SET log_min_duration_statement = -1;
\getenv db POSTGRES_DB
\getenv ingest_pw POSTGRES_INGEST_PASSWORD
\getenv persist_pw POSTGRES_PERSIST_PASSWORD
\getenv workers_pw POSTGRES_WORKERS_PASSWORD
\getenv alerts_pw POSTGRES_ALERTS_PASSWORD
\getenv api_pw POSTGRES_API_PASSWORD
BEGIN;

-- The users, created once; their passwords and attributes set every run.
SELECT format('CREATE ROLE %I', r) FROM unnest(ARRAY[
	'pulsesync_ingest', 'pulsesync_persist', 'pulsesync_workers', 'pulsesync_alerts', 'pulsesync_api'
]) AS r WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r) \gexec
ALTER ROLE pulsesync_ingest LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'ingest_pw';
ALTER ROLE pulsesync_persist LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'persist_pw';
ALTER ROLE pulsesync_workers LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'workers_pw';
ALTER ROLE pulsesync_alerts LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'alerts_pw';
ALTER ROLE pulsesync_api LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD :'api_pw';

-- Only these users and the superuser may connect to the database, and only
-- the superuser to the cluster's others (postgres, template1).
REVOKE CONNECT, TEMPORARY ON DATABASE :"db", postgres, template1 FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO pulsesync_ingest, pulsesync_persist, pulsesync_workers, pulsesync_alerts, pulsesync_api;

-- Start each user from nothing, so a grant removed below is removed.
-- (Revoking on a table revokes its column privileges too.) The identity
-- columns' sequences need no grant: an insert's default draws from them
-- without one.
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM pulsesync_ingest, pulsesync_persist, pulsesync_workers, pulsesync_alerts, pulsesync_api;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM pulsesync_ingest, pulsesync_persist, pulsesync_workers, pulsesync_alerts, pulsesync_api;

-- ingest: looks up which patient each device belongs to.
GRANT SELECT (id, patient_id) ON devices TO pulsesync_ingest;

-- persist: stores frames and alerts. ON CONFLICT (...) DO NOTHING needs
-- SELECT on the conflict target's columns, the dedup keys, so it gets those
-- and no others: it can't read the vitals it stores.
GRANT INSERT ON telemetry, alerts TO pulsesync_persist;
GRANT SELECT (device_id, seq, sent_at) ON telemetry TO pulsesync_persist;
GRANT SELECT (alert_id, sent_at) ON alerts TO pulsesync_persist;

-- workers: reads the rules and the patients' wards (and LISTENs on
-- thresholds_changed, which needs no privilege). Not the patients' names.
GRANT SELECT ON thresholds TO pulsesync_workers;
GRANT SELECT (id, ward) ON patients TO pulsesync_workers;

-- alerts: records each alert's hops, and finds and prunes its recipients'
-- phones.
GRANT SELECT, INSERT, UPDATE ON alert_hops TO pulsesync_alerts;
GRANT SELECT, DELETE ON fcm_tokens TO pulsesync_alerts;
GRANT SELECT ON follows TO pulsesync_alerts;
GRANT SELECT (id, ward) ON patients TO pulsesync_alerts;

-- api: reads everything it serves, and edits thresholds, phones, follows
-- and receipts. Its row locks (SELECT ... FOR NO KEY UPDATE on patients and
-- staff) need UPDATE on some column: created_at, which it never writes.
GRANT SELECT ON patients, devices, staff, thresholds, threshold_changes, telemetry, alerts,
	alert_hops, alert_receipts, fcm_tokens, follows TO pulsesync_api;
GRANT INSERT, UPDATE, DELETE ON thresholds, fcm_tokens TO pulsesync_api;
GRANT INSERT, DELETE ON follows TO pulsesync_api;
GRANT INSERT ON threshold_changes, alert_receipts TO pulsesync_api;
GRANT UPDATE (created_at) ON patients, staff TO pulsesync_api;

-- What each user may consume (#170), so a runaway or compromised service
-- can't starve the others.
--   connections: its pool (set in its code; workers: the pool and its
--     LISTEN connection) times 3, as `make redeploy` briefly runs a third
--     copy, plus 6 for the integration tests (stacktest.ServicePoolDSN: the
--     alert service's user is used by three test packages at once). The
--     sum, 81, leaves the rest of max_connections (patroni.yml) to the
--     superuser and Patroni.
--   seconds: how long one of its statements or transactions may run, 5 s
--     past its own longest client-side timeout (10 s for each query, 5 s for
--     the alert service's), so a working service gives up first. pgx then
--     closes the connection rather than cancel the query, so the server
--     checks every second whether the client is still there
--     (client_connection_check_interval) and ends the query if not, which
--     frees the connection for the limit too.
CREATE TEMP TABLE service_limits (role name PRIMARY KEY, connections int, seconds int) ON COMMIT DROP;
INSERT INTO service_limits VALUES
	('pulsesync_ingest', 12, 15),  -- pool 2
	('pulsesync_persist', 15, 15), -- pool 3
	('pulsesync_workers', 12, 15), -- pool 1, LISTEN 1
	('pulsesync_alerts', 12, 10),  -- pool 2
	('pulsesync_api', 30, 15);     -- pool 8
-- The user can't change its connection limit or temp_file_limit, which caps
-- the temporary files each of its connections may write (sorts that spill,
-- WITH HOLD cursors) at 256 MB, 20 GB for all 81. It can turn its timeouts
-- off (SET statement_timeout = 0), as any session setting: the job below
-- enforces them.
SELECT format('ALTER ROLE %I CONNECTION LIMIT %s', role, connections),
	format('ALTER ROLE %I SET statement_timeout = %L', role, seconds || 's'),
	format('ALTER ROLE %I SET transaction_timeout = %L', role, seconds || 's'),
	format('ALTER ROLE %I SET idle_in_transaction_session_timeout = %L', role, seconds || 's'),
	format('ALTER ROLE %I SET client_connection_check_interval = %L', role, '1s'),
	format('ALTER ROLE %I SET temp_file_limit = %L', role, '256MB')
FROM service_limits \gexec

-- A TimescaleDB job, run every 10 s on the primary as the superuser, ends
-- the connection of any of these users whose transaction, or statement,
-- has run margin_seconds past its limit: one that waits, runs or sits idle
-- in a transaction, or a DO block that commits as it goes (each commit
-- starts a new transaction, not a new statement). It logs the user, the
-- backend's pid and how long; the ended backend itself logs the statement
-- it was running, without its parameters. Replaced on every run, so its
-- limits are the ones above. It doesn't run on the standby.
CREATE OR REPLACE PROCEDURE public.end_overrunning_service_transactions(job_id int, config jsonb)
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $proc$
DECLARE
	r record;
BEGIN
	FOR r IN
		SELECT a.pid, a.usename, now() - least(a.xact_start, CASE WHEN a.state <> 'idle' THEN a.query_start END) AS ran
		FROM pg_stat_activity a
		JOIN jsonb_each_text(config -> 'limits') l ON l.key = a.usename
		CROSS JOIN LATERAL (SELECT now() - make_interval(secs => (l.value::int + (config ->> 'margin_seconds')::int)::float8) AS cutoff) c
		WHERE a.backend_type = 'client backend'
			AND (a.xact_start < c.cutoff OR a.state <> 'idle' AND a.query_start < c.cutoff)
	LOOP
		IF pg_terminate_backend(r.pid) THEN
			RAISE LOG 'end_overrunning_service_transactions: ended % backend % after %', r.usename, r.pid, r.ran;
		END IF;
	END LOOP;
END
$proc$;
REVOKE EXECUTE ON PROCEDURE public.end_overrunning_service_transactions(int, jsonb) FROM PUBLIC;
SELECT delete_job(job_id) FROM timescaledb_information.jobs
WHERE proc_schema = 'public' AND proc_name = 'end_overrunning_service_transactions' \g /dev/null
SELECT add_job('public.end_overrunning_service_transactions', interval '10 seconds',
	config => jsonb_build_object('margin_seconds', 5,
		'limits', (SELECT jsonb_object_agg(role, seconds) FROM service_limits))) \g /dev/null

-- PostgreSQL lets any user create large objects, with no grant, which could
-- fill the disk; no service uses them. (The server-side lo_import is the
-- superuser's already; revoked too, in case.)
REVOKE EXECUTE ON FUNCTION lo_create(oid), lo_creat(integer), lo_from_bytea(oid, bytea),
	lo_import(text), lo_import(text, oid) FROM PUBLIC;

-- Session-level advisory locks outlive their transaction, so an idle
-- session could hold one for ever, out of the job's sight: the API's ward
-- and receipt locks, say, or enough of them to fill the lock table. The
-- services take only transaction-level ones (pg_advisory_xact_lock), which
-- stay granted. migrate takes session-level ones, as the superuser.
REVOKE EXECUTE ON FUNCTION pg_advisory_lock(bigint), pg_advisory_lock(int, int),
	pg_advisory_lock_shared(bigint), pg_advisory_lock_shared(int, int),
	pg_try_advisory_lock(bigint), pg_try_advisory_lock(int, int),
	pg_try_advisory_lock_shared(bigint), pg_try_advisory_lock_shared(int, int) FROM PUBLIC;

COMMIT;
EOF
