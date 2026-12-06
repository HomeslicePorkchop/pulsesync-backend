#!/bin/sh
# Starts a TimescaleDB node (#167): puts its TLS key and certificate, mounted
# read-only from infra/pg-tls/<node>/ and owned by whoever ran init-env.sh,
# where PostgreSQL accepts them (a key file must belong to its user and be
# readable by no one else), then runs Patroni. The key stays encrypted:
# PostgreSQL opens it with ssl_passphrase_command (patroni.yml).
set -eu
umask 077
mkdir -p /home/postgres/tls
for f in postgres.key postgres.crt ca.pem; do
	cp "/etc/pg-tls/$f" "/home/postgres/tls/$f"
done
chmod 600 /home/postgres/tls/*
exec patroni /etc/patroni/patroni.yml
