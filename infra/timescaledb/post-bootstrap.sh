#!/bin/sh
# Run by Patroni once, on the node that creates the cluster, after initdb
# (#140): creates POSTGRES_DB, as the single node's image did, unless it
# exists already (postgres does). Patroni passes a connection string for its
# superuser as $1. The migrations create the timescaledb extension in it.
set -eu
psql -v ON_ERROR_STOP=1 -d "$1" -v db="$POSTGRES_DB" <<'EOF'
SELECT format('CREATE DATABASE %I', :'db')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'db') \gexec
EOF
