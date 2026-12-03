# kafka-init's script (see docker-compose.yml): creates the topics, then sets
# each service's SCRAM password and ACLs (#79). Safe to re-run: existing
# topics are kept, passwords are replaced with the ones in infra/.env, and
# ACLs are added if missing.
#
# Each service may only use what it needs. Read and Write include Describe;
# Write also lets ingest's and the workers' producers be idempotent.
set -eu
bin=/opt/kafka/bin
cfg=/etc/kafka/pulsesync/admin.properties

topics() { "$bin/kafka-topics.sh" --bootstrap-server kafka:9095 --command-config "$cfg" "$@"; }
create() { topics --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1; }

create telemetry "$TELEMETRY_PARTITIONS"
create alerts "$ALERTS_PARTITIONS"
# Alert conditions closing (#36), keyed by patient like alerts.
create alert-clears "$ALERTS_PARTITIONS"
create device-status "$DEVICE_STATUS_PARTITIONS"
topics --describe --topic telemetry,alerts,alert-clears,device-status | grep PartitionCount

# user NAME PASSWORD sets NAME's SCRAM-SHA-512 password. It's passed in a
# file, not on the command line, where other processes could read it.
umask 077
pwfile=$(mktemp)
trap 'rm -f "$pwfile"' EXIT
user() {
	printf 'SCRAM-SHA-512=password=%s\n' "$2" >"$pwfile"
	"$bin/kafka-configs.sh" --bootstrap-server kafka:9095 --command-config "$cfg" \
		--alter --entity-type users --entity-name "$1" --add-config-file "$pwfile"
}
# allow NAME ARGS... allows NAME every operation for every resource in ARGS.
allow() {
	name=$1
	shift
	"$bin/kafka-acls.sh" --bootstrap-server kafka:9095 --command-config "$cfg" \
		--add --allow-principal "User:$name" "$@" >/dev/null
}

# admin is a super user (KAFKA_SUPER_USERS), so it needs no ACLs. Its SCRAM
# password lets the integration tests connect on EXTERNAL.
user admin "$PULSESYNC_ADMIN_PASSWORD"

# The consumer groups are the services' defaults (PERSIST_GROUP etc.); a
# service given another group can't join it.
user ingest "$KAFKA_INGEST_PASSWORD"
allow ingest --operation Write --topic telemetry

user persist "$KAFKA_PERSIST_PASSWORD"
allow persist --operation Read --topic telemetry --group persist

user workers "$KAFKA_WORKERS_PASSWORD"
allow workers --operation Read --topic telemetry --group workers
allow workers --operation Write --topic alerts --topic alert-clears --topic device-status

user alerts "$KAFKA_ALERTS_PASSWORD"
allow alerts --operation Read --topic alerts --group alerts

# The API's live feed reads without a consumer group.
user api "$KAFKA_API_PASSWORD"
allow api --operation Read --topic telemetry --topic alerts --topic alert-clears --topic device-status

# Kafka UI browses everything but can't write or join a group.
user kafka-ui "$KAFKA_UI_PASSWORD"
allow kafka-ui --operation Read --operation DescribeConfigs --topic '*'
allow kafka-ui --operation Describe --group '*'
allow kafka-ui --operation Describe --operation DescribeConfigs --cluster

echo "Kafka users and ACLs set."
