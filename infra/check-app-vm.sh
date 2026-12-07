#!/bin/sh
# Run by `make up PART=app` (#176): refuses to start an app VM that holds any
# of the data tier's secrets. An app VM's containers use none of them
# (compose.app.yml interpolates only the services' own), so one found here
# would only let a compromised app VM log in to the data stores as an
# administrator, over the VPC. Copy an app VM only the settings and CAs
# infra/README.md lists ("Running the parts on separate hosts").
set -eu
cd "$(dirname "$0")"

# The data tier's secrets: its users' passwords (and the hash of Kafka
# admin's, #177), the keys' passwords, and the monitoring's. Empty is fine,
# as is a setting that isn't there.
data_secrets="POSTGRES_PASSWORD POSTGRES_REPLICATION_PASSWORD POSTGRES_TLS_KEY_PASSWORD
PATRONI_RESTAPI_PASSWORD ETCD_ROOT_PASSWORD ETCD_PATRONI_PASSWORD ETCD_HEALTHCHECK_PASSWORD
KAFKA_ADMIN_PASSWORD KAFKA_ADMIN_PASSWORD_SHA256 KAFKA_TLS_KEY_PASSWORD KAFKA_UI_PASSWORD KAFKA_TESTS_PASSWORD KAFKA_BENCH_PASSWORD
REDIS_REPLICATION_PASSWORD REDIS_SENTINEL_PASSWORD REDIS_SENTINEL_PEER_PASSWORD
REDIS_HEALTHCHECK_PASSWORD REDIS_TLS_KEY_PASSWORD
GRAFANA_ADMIN_PASSWORD ALERTMANAGER_DISCORD_WEBHOOK_URL ALERTMANAGER_WATCHDOG_URL"

found=
for k in $data_secrets; do
	# In infra/.env with a value, written as compose reads it (`export`,
	# spaces, `=` or `:`), or in the environment, which compose also reads.
	if grep -Eq "^[[:space:]]*(export[[:space:]]+)?$k[[:space:]]*[=:][[:space:]]*[^[:space:]#]" .env ||
		[ -n "$(printenv "$k" || true)" ]; then
		found="$found $k"
	fi
done
# The data stores' private keys: Kafka's (in kafka.pem), each Redis server's
# and Sentinel's, and each TimescaleDB node's.
for f in kafka-tls/kafka.pem redis-tls/*/redis.key pg-tls/*/*.key; do
	[ ! -e "$f" ] || found="$found infra/$f"
done
if [ -n "$found" ]; then
	echo "an app VM must not hold the data tier's secrets, found:$found" >&2
	echo "remove them: copy an app VM only what infra/README.md lists (\"Running the parts on separate hosts\")" >&2
	exit 2
fi
