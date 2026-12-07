#!/bin/sh
# Tests ports.sh (#176) in the Redis image, with its busybox sh and sed:
# `make redis-ports-check`. A volume from before the servers' and Sentinels'
# ports were set apart has the old ports saved in its config; fix_ports must
# set each name's port, leave everything else alone, and do nothing more
# when run again. port_of and own_port must refuse names and ports
# REDIS_PORTS doesn't give.
set -eu
dir=$(dirname "$0")
only() {
	case $2 in
	"" | *[!$1]*) echo "$0: $3 may only contain $4" >&2 && exit 1 ;;
	esac
}
REDIS_PORTS=redis.pulsesync.internal:6379,redis-replica.pulsesync.internal:6380,redis-sentinel-1.pulsesync.internal:26379,redis-sentinel-2.pulsesync.internal:26380,redis-sentinel-3.pulsesync.internal:26381
REDIS_PORT=26380
. "$dir/ports.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failed=0
check() { # NAME GOT WANT
	if ! diff -u "$3" "$2" >"$tmp/diff"; then
		echo "FAIL: $1" && cat "$tmp/diff" && failed=1
	else
		echo "ok: $1"
	fi
}

# A Sentinel's config after a failover to the replica, from before the change.
cat >"$tmp/sentinel.conf" <<'EOF'
sentinel monitor pulsesync redis-replica.pulsesync.internal 6379 2
sentinel known-replica pulsesync redis.pulsesync.internal 6379
sentinel known-sentinel pulsesync redis-sentinel-1.pulsesync.internal 26379 1a2b
sentinel known-sentinel pulsesync redis-sentinel-3.pulsesync.internal 26379 3c4d
sentinel announce-ip redis-sentinel-2.pulsesync.internal
sentinel down-after-milliseconds pulsesync 5000
EOF
cat >"$tmp/sentinel.want" <<'EOF'
sentinel monitor pulsesync redis-replica.pulsesync.internal 6380 2
sentinel known-replica pulsesync redis.pulsesync.internal 6379
sentinel known-sentinel pulsesync redis-sentinel-1.pulsesync.internal 26379 1a2b
sentinel known-sentinel pulsesync redis-sentinel-3.pulsesync.internal 26381 3c4d
sentinel announce-ip redis-sentinel-2.pulsesync.internal
sentinel down-after-milliseconds pulsesync 5000
EOF
fix_ports "$tmp/sentinel.conf"
check "a Sentinel's saved addresses get their ports" "$tmp/sentinel.conf" "$tmp/sentinel.want"
fix_ports "$tmp/sentinel.conf"
check "running it again changes nothing" "$tmp/sentinel.conf" "$tmp/sentinel.want"

# The first server, demoted to a replica of the second by that failover.
printf 'replicaof redis-replica.pulsesync.internal 6379\nmasteruser replication\n' >"$tmp/redis.conf"
printf 'replicaof redis-replica.pulsesync.internal 6380\nmasteruser replication\n' >"$tmp/redis.want"
fix_ports "$tmp/redis.conf"
check "a server's replicaof gets the primary's port" "$tmp/redis.conf" "$tmp/redis.want"

# A name that only contains another (redis.pulsesync.internal is in neither
# line) and other directives are left alone.
printf 'replica-announce-ip redis.pulsesync.internal\nreplicaof redis-replica.pulsesync.internal 6380\n' >"$tmp/other.conf"
cp "$tmp/other.conf" "$tmp/other.want"
fix_ports "$tmp/other.conf"
check "nothing else changes" "$tmp/other.conf" "$tmp/other.want"

[ "$(port_of redis-sentinel-3.pulsesync.internal)" = 26381 ] && echo "ok: port_of" || { echo "FAIL: port_of" && failed=1; }
[ "$(own_port redis-sentinel-2.pulsesync.internal)" = 26380 ] && echo "ok: own_port" || { echo "FAIL: own_port" && failed=1; }
if (port_of nowhere.pulsesync.internal) >/dev/null 2>&1; then echo "FAIL: port_of accepted an unknown name" && failed=1; else echo "ok: port_of refuses an unknown name"; fi
if (own_port redis-sentinel-1.pulsesync.internal) >/dev/null 2>&1; then echo "FAIL: own_port accepted another's port" && failed=1; else echo "ok: own_port refuses another's port"; fi
if (REDIS_PORTS='redis.pulsesync.internal:6379 maxmemory 1' && . "$dir/ports.sh") >/dev/null 2>&1; then
	echo "FAIL: ports.sh accepted a space in REDIS_PORTS" && failed=1
else
	echo "ok: ports.sh refuses a space in REDIS_PORTS"
fi
exit $failed
