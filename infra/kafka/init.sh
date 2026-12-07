# kafka-init's script (see docker-compose.yml): creates the topics, then sets
# each service's SCRAM password and ACLs (#79). Safe to re-run: existing
# topics are kept, and the users and ACLs are made to match this file
# (#103): passwords are replaced with the ones in infra/.env, missing ACLs are
# added, and SCRAM users and ACLs this file doesn't list are removed, so a
# retired user can't log in and a dropped ACL stops applying.
#
# Each service may only use what it needs. Read and Write include Describe;
# Write also lets ingest's and the workers' producers be idempotent.
set -eu
bin=/opt/kafka/bin
cfg=/etc/kafka/pulsesync/admin.properties

# secret NAME prints setting NAME, or the contents of the file named by
# NAME_FILE (e.g. a Docker secret) without line endings, as the services read
# it. Setting both is an error, and so is anything but letters and digits:
# passwords are embedded in Kafka's settings unescaped.
secret() {
	eval "file=\${${1}_FILE:-} value=\${$1:-}"
	if [ -n "$file" ]; then
		if [ -n "$value" ]; then
			echo "init.sh: set $1 or ${1}_FILE, not both" >&2
			return 1
		fi
		# $(...) drops the trailing newlines; then a Windows line ending's CR.
		value=$(cat "$file")
		value=${value%"$(printf '\r')"}
	fi
	case $value in
	*[!A-Za-z0-9]*)
		echo "init.sh: $1 must be letters and digits only" >&2
		return 1
		;;
	esac
	printf '%s' "$value"
}

# admin.properties reads admin's password from the compose secret
# kafka_admin_password (#177).

# A shared deployment (PULSESYNC_ENV=shared) must not have the integration
# tests' user, which can write forged telemetry and alerts (#103, #177):
# refuse to set it up there, rather than create it. (make up's init-env.sh
# refuses it before Kafka starts; this catches a kafka-init run otherwise.)
# Nor Kafka UI's, which can read every topic and whose UI doesn't run there:
# refused likewise. Empty, both users and their ACLs are removed below.
ui_user=
case ${PULSESYNC_ENV:-dev} in
dev) ui_user=required ;;
shared)
	if [ -n "${KAFKA_TESTS_PASSWORD:-}${KAFKA_TESTS_PASSWORD_FILE:-}" ]; then
		echo "init.sh: KAFKA_TESTS_PASSWORD must be empty where PULSESYNC_ENV is shared: the integration tests' user can write to every service topic" >&2
		exit 1
	fi
	if [ -n "${KAFKA_UI_PASSWORD:-}${KAFKA_UI_PASSWORD_FILE:-}" ]; then
		echo "init.sh: KAFKA_UI_PASSWORD must be empty where PULSESYNC_ENV is shared: Kafka UI's user can read every service topic, and the UI doesn't run there" >&2
		exit 1
	fi
	;;
*)
	echo "init.sh: PULSESYNC_ENV must be dev or shared, not \"$PULSESYNC_ENV\"" >&2
	exit 1
	;;
esac

# Every node, so the tools find one that answers. (Compose only starts
# kafka-init once all three are healthy.)
bootstrap=kafka-1:9095,kafka-2:9095,kafka-3:9095
topics() { "$bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --command-config "$cfg" "$@"; }
# A replica on each of the three nodes, and a write acknowledged once two
# have it (#137). Set on the topic, not only as the brokers' default, so it
# stays with the topic.
create() {
	topics --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 3 \
		--config min.insync.replicas=2
}

create telemetry "$TELEMETRY_PARTITIONS"
create alerts "$ALERTS_PARTITIONS"
# Alert conditions closing (#36), keyed by patient like alerts.
create alert-clears "$ALERTS_PARTITIONS"
create device-status "$DEVICE_STATUS_PARTITIONS"
described=$(topics --describe --topic telemetry,alerts,alert-clears,device-status | grep PartitionCount)
echo "$described"

# partitions TOPIC SETTING warns if TOPIC's partition count isn't SETTING's
# value: --if-not-exists leaves an existing topic as it is, so a changed
# setting does nothing until Kafka's data is wiped (#143). Not an error, so
# make up still works on a stack that hasn't been migrated.
partitions() {
	eval "want=\${$2}"
	have=$(echo "$described" | sed -n "s/^Topic: $1[[:space:]].*PartitionCount: \([0-9]*\).*/\1/p")
	if [ "$have" != "$want" ]; then
		echo "init.sh: WARNING: topic $1 has ${have:-an unknown number of} partitions, but $2=$want. kafka-init never changes an existing topic: see \"Changing a partition count\" in infra/README.md." >&2
	fi
}
partitions telemetry TELEMETRY_PARTITIONS
partitions alerts ALERTS_PARTITIONS
partitions alert-clears ALERTS_PARTITIONS
partitions device-status DEVICE_STATUS_PARTITIONS

# replicas TOPIC warns if TOPIC doesn't have 3 replicas, e.g. one created by
# hand or before #137 on data carried over: it's lost with its node, and the
# brokers' min.insync.replicas of 2 refuses its acks=all writes. Not an
# error, like partitions; see "Kafka nodes" in infra/README.md.
replicas() {
	have=$(echo "$described" | sed -n "s/^Topic: $1[[:space:]].*ReplicationFactor: \([0-9]*\).*/\1/p")
	if [ "$have" != 3 ]; then
		echo "init.sh: WARNING: topic $1 has ${have:-an unknown number of} replicas, not 3, so its writes fail. kafka-init never changes an existing topic: see \"Moving to three Kafka nodes\" in infra/README.md." >&2
	fi
}
for t in telemetry alerts alert-clears device-status; do
	replicas "$t"
done

umask 077
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
# The users and ACLs set below, one per line, to compare with the broker's.
: >"$tmp/users"
: >"$tmp/acls"

# listed LINE FILE reports whether FILE holds the line LINE. A grep error
# stops the script: its exit 2 would otherwise read as "not listed", and a
# listed user or ACL would be removed.
listed() {
	rc=0
	grep -qxF "$1" "$2" || rc=$?
	if [ "$rc" -gt 1 ]; then
		echo "init.sh: grep failed reading $2" >&2
		exit 1
	fi
	return "$rc"
}

configs() { "$bin/kafka-configs.sh" --bootstrap-server "$bootstrap" --command-config "$cfg" "$@"; }
acls() { "$bin/kafka-acls.sh" --bootstrap-server "$bootstrap" --command-config "$cfg" "$@"; }

# user NAME SETTING sets NAME's SCRAM-SHA-512 password to SETTING's value
# (see secret). It's passed in a file, not on the command line, where other
# processes could read it. An empty password is an error, unless OPTIONAL is
# given: then NAME isn't set, and is removed if it exists.
user() {
	password=$(secret "$2")
	if [ -z "$password" ]; then
		if [ "${3:-}" = optional ]; then
			return
		fi
		echo "init.sh: $2 is empty" >&2
		return 1
	fi
	printf 'SCRAM-SHA-512=password=%s\n' "$password" >"$tmp/password"
	configs --alter --entity-type users --entity-name "$1" --add-config-file "$tmp/password"
	rm -f "$tmp/password"
	echo "$1" >>"$tmp/users"
}

# allow NAME TYPE RESOURCES OPERATIONS [prefixed] allows user NAME each of the
# comma-separated OPERATIONS (e.g. Read,Write) on each of the comma-separated
# RESOURCES of TYPE (topic, group or cluster), named exactly or, with
# prefixed, by prefix. Skipped if NAME's password wasn't set, so an optional
# user's ACLs are removed with it.
allow() {
	listed "$1" "$tmp/users" || return 0
	pattern=${5:-literal}
	set -- "$1" "$2" "$(echo "$3" | tr , ' ')" "$(echo "$4" | tr , ' ')" "$pattern"
	args=""
	for op in $4; do
		args="$args --operation $op"
		for res in $3; do
			# The broker's own format, as parsed from its listing below.
			name=$res
			[ "$2" != cluster ] || name=kafka-cluster
			printf '%s\t%s\t%s\tUser:%s\t*\t%s\tALLOW\n' "$(echo "$2" | tr a-z A-Z)" "$name" "$(echo "$5" | tr a-z A-Z)" \
				"$1" "$(echo "$op" | sed 's/\([a-z]\)\([A-Z]\)/\1_\2/g' | tr a-z A-Z)" >>"$tmp/acls"
		done
	done
	for res in $3; do
		if [ "$2" = cluster ]; then
			args="$args --cluster"
		else
			args="$args --$2 $res"
		fi
	done
	# Resource names are letters, digits, dots, dashes and underscores, so
	# splitting $args on spaces is safe.
	# shellcheck disable=SC2086
	acls --add --allow-principal "User:$1" --resource-pattern-type "$5" $args >/dev/null
}

# The consumer groups are the services' defaults (PERSIST_GROUP etc.); a
# service given another group can't join it.
user ingest KAFKA_INGEST_PASSWORD
allow ingest topic telemetry Write

user persist KAFKA_PERSIST_PASSWORD
allow persist topic telemetry,alerts Read
allow persist group persist,persist-alerts Read

user workers KAFKA_WORKERS_PASSWORD
allow workers topic telemetry Read
allow workers group workers Read
allow workers topic alerts,alert-clears,device-status Write

user alerts KAFKA_ALERTS_PASSWORD
allow alerts topic alerts Read
allow alerts group alerts Read

# The API's live feed reads without a consumer group.
user api KAFKA_API_PASSWORD
allow api topic telemetry,alerts,alert-clears,device-status Read

# Kafka UI browses the services' topics and groups but can't write or join a
# group. They're named, so it can't read __consumer_offsets or a topic added
# later.
# Required where PULSESYNC_ENV is dev, so a missing password is an error
# rather than a UI that can't log in; empty (and so removed) where shared.
if [ "$ui_user" = required ]; then
	user kafka-ui KAFKA_UI_PASSWORD
else
	user kafka-ui KAFKA_UI_PASSWORD optional
fi
allow kafka-ui topic telemetry,alerts,alert-clears,device-status Read,DescribeConfigs
allow kafka-ui group persist,persist-alerts,workers,alerts Describe
allow kafka-ui cluster kafka-cluster Describe,DescribeConfigs

# The integration tests (`make test-integration`) read and write the
# services' topics as each service would, create and delete their own it-*
# topics and consumer groups, and follow the workers' and the alert service's
# groups (the failover test checks the alert service consumes, #137). Never created
# where KAFKA_TESTS_PASSWORD is empty, as it should be in a shared deployment:
# this user can write forged telemetry.
user integration-tests KAFKA_TESTS_PASSWORD optional
allow integration-tests topic telemetry,alerts,alert-clears,device-status Read,Write
allow integration-tests topic it- Create,Delete,Read,Write prefixed
allow integration-tests group it- Read,Delete prefixed
allow integration-tests group workers,alerts Describe

# The benchmarks' alert recorder (pulsesync-sim-bench's alertwatch) reads the
# alerts topic without a consumer group, to time each alert's delivery.
# Never created where KAFKA_BENCH_PASSWORD is empty: alerts name patients, so
# a shared deployment that isn't being benchmarked shouldn't have the user.
user bench KAFKA_BENCH_PASSWORD optional
allow bench topic alerts Read

# admin is a super user (KAFKA_SUPER_USERS) that logs in with PLAIN on BROKER
# only, so it isn't listed: it has no SCRAM password, and can't log in on
# INTERNAL or EXTERNAL.

# list_found lists the broker's users and ACLs to files, so a failed listing
# stops the script, and fails if any set above is missing from them, which
# also checks they're parsed right before anything is removed. Fields are
# tab-separated: names may hold spaces.
tab=$(printf '\t')
list_found() {
	# set -e doesn't apply in an until condition, so check each listing.
	: >"$tmp/missing"
	configs --describe --entity-type users >"$tmp/users-listed" || {
		echo "(listing the broker's users failed)" >"$tmp/missing"
		return 1
	}
	sed -n "s/^SCRAM credential configs for user-principal '\(.*\)' are \(.*\)$/\1$tab\2/p" "$tmp/users-listed" >"$tmp/users-found"
	acls --list >"$tmp/acls-listed" || {
		echo "(listing the broker's ACLs failed)" >"$tmp/missing"
		return 1
	}
	# TYPE NAME PATTERN PRINCIPAL HOST OPERATION PERMISSION, as in $tmp/acls.
	awk '
		/^Current ACLs for resource/ {
			match($0, /resourceType=[^,]*/); type = substr($0, RSTART + 13, RLENGTH - 13)
			match($0, /, name=.*, patternType=/); name = substr($0, RSTART + 7, RLENGTH - 21)
			match($0, /patternType=[A-Z]*/); pattern = substr($0, RSTART + 12, RLENGTH - 12)
			next
		}
		/^[ \t]*\(principal=/ {
			sub(/^[ \t]*\(principal=/, ""); sub(/\)[ \t]*$/, "")
			n = split($0, f, /, (host|operation|permissionType)=/)
			if (n == 4) print type "\t" name "\t" pattern "\t" f[1] "\t" f[2] "\t" f[3] "\t" f[4]
		}' "$tmp/acls-listed" >"$tmp/acls-found"
	cut -f1 "$tmp/users-found" >"$tmp/user-names"
	missing "$tmp/user-names" "$tmp/users"
	missing "$tmp/acls-found" "$tmp/acls"
	[ ! -s "$tmp/missing" ]
}

# missing FOUND WANTED adds the lines of WANTED that aren't in FOUND to
# $tmp/missing. grep exits 1 when there are none, and 2 on an error.
missing() {
	rc=0
	grep -vxFf "$1" "$2" >>"$tmp/missing" || rc=$?
	if [ "$rc" -gt 1 ]; then
		echo "init.sh: grep failed comparing $1 with $2" >&2
		exit 1
	fi
}

# The broker may take a moment to list what was just set.
tries=0
until list_found; do
	tries=$((tries + 1))
	if [ "$tries" -ge 3 ]; then
		echo "init.sh: the broker's listing failed or lacks these users or ACLs, so nothing was removed:" >&2
		cat "$tmp/missing" >&2
		exit 1
	fi
	sleep 2
done

# Remove the SCRAM credentials of every user not set above, of each mechanism.
while IFS=$tab read -r name mechanisms; do
	listed "$name" "$tmp/users" && continue
	for m in $(echo "$mechanisms" | tr , '\n' | sed 's/=.*//'); do
		configs --alter --entity-type users --entity-name "$name" --delete-config "$m" >/dev/null
	done
	echo "Removed Kafka user $name."
done <"$tmp/users-found"

# Remove every ACL not allowed above. Removing after adding means no service
# is ever without an ACL it needs. DENY ACLs only take access away, so one
# added by hand (e.g. to block a leaked user) is kept. An ACL this script
# can't remove fails the run once the rest are done.
failed=""
rc=0
grep -vxFf "$tmp/acls" "$tmp/acls-found" >"$tmp/acls-extra" || rc=$?
if [ "$rc" -gt 1 ]; then
	echo "init.sh: grep failed comparing the broker's ACLs with this script's" >&2
	exit 1
fi
while IFS=$tab read -r type name pattern principal host op permission; do
	if [ "$permission" = DENY ]; then
		echo "Kept Kafka ACL: DENY $principal $op on $type $name ($pattern, host $host)."
		continue
	fi
	case $type in
	TOPIC) resource="--topic" ;;
	GROUP) resource="--group" ;;
	CLUSTER) resource="--cluster" ;;
	TRANSACTIONAL_ID) resource="--transactional-id" ;;
	DELEGATION_TOKEN) resource="--delegation-token" ;;
	USER) resource="--user-principal" ;;
	*)
		echo "init.sh: can't remove an ACL on a $type: $name" >&2
		failed=1
		continue
		;;
	esac
	# kafka-acls.sh takes operations as e.g. DescribeConfigs, not DESCRIBE_CONFIGS.
	op=$(echo "$op" | awk -F_ '{ for (i = 1; i <= NF; i++) printf "%s%s", substr($i, 1, 1), tolower(substr($i, 2)) }')
	if [ "$resource" = --cluster ]; then
		acls --remove --force --allow-principal "$principal" --allow-host "$host" --operation "$op" --cluster --resource-pattern-type "$pattern" >/dev/null
	else
		acls --remove --force --allow-principal "$principal" --allow-host "$host" --operation "$op" "$resource" "$name" --resource-pattern-type "$pattern" >/dev/null
	fi
	echo "Removed Kafka ACL: $principal $op on $type $name ($pattern, host $host)."
done <"$tmp/acls-extra"
if [ -n "$failed" ]; then
	echo "init.sh: remove the ACLs above with kafka-acls.sh --remove" >&2
	exit 1
fi

echo "Kafka users and ACLs set."
