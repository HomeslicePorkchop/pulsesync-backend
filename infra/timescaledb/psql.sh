#!/bin/sh
# Runs psql against whichever TimescaleDB node is the primary (#140), as
# POSTGRES_USER on POSTGRES_DB, with any arguments given. Run inside either
# node's container: `docker compose exec timescaledb-1 sh /etc/patroni/psql.sh
# ...` (the Makefile's psql targets pick a running node). The user, database
# and password reach psql through the environment, never the command line or
# the connection string, so no value is parsed as a setting. Over TLS,
# checking the node's certificate (#167).
set -eu
export PGUSER="$POSTGRES_USER" PGDATABASE="$POSTGRES_DB" PGPASSWORD="$POSTGRES_PASSWORD"
exec psql "host=timescaledb-1.pulsesync.internal,timescaledb-2.pulsesync.internal port=5432,5433 sslmode=verify-full sslrootcert=/home/postgres/tls/ca.pem target_session_attrs=read-write connect_timeout=5" "$@"
