#!/bin/sh
# Sets each service's own TimescaleDB user, its password and its privileges
# (#167), on the primary, then exits. Run by `make up` after migrate, as the
# grants name the tables. Safe to re-run: passwords changed in infra/.env are
# set again, and each user's privileges are first revoked, then granted
# again, so this file is the whole list, as kafka-init's is for Kafka's ACLs.
# A migration that adds a table a service uses needs a line here too. The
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
	"host=timescaledb-1.pulsesync.internal,timescaledb-2.pulsesync.internal port=5432 sslmode=verify-full sslrootcert=/etc/pg-tls/ca.pem target_session_attrs=read-write connect_timeout=5" <<'EOF'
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

COMMIT;
EOF
