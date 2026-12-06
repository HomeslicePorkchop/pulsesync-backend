#!/bin/sh
# Starts one of the three Redis Sentinels (#139; see "Redis failover" in
# infra/README.md). Two of them must agree the primary is down before one
# promotes the replica, so the failover still happens with any one Sentinel
# stopped.
#
# Sentinel keeps its state (the current primary, the replica, the other
# Sentinels, the epoch) in its config file and rewrites it as things change,
# so the file lives in the Sentinel's volume and is created only on its
# first start. Every setting this script owns (TLS, the users and their
# passwords) is written again on every start, after deleting whatever a
# rewrite saved of it, so changing a password in infra/.env takes effect.
#
# Users on the Sentinel (see "Redis security" in infra/README.md):
#   pulsesync  the services: only asking which server is the primary and
#              hearing about failovers. It can't repoint, reset or
#              reconfigure the Sentinel.
#   peer       the other Sentinels (sentinel-user/sentinel-pass): only what
#              Sentinels send each other (PING, the hello messages, and the
#              vote on whether the primary is down).
#   default    off.
# The Sentinel logs in to the Redis servers as their sentinel user.
#
# It runs as root, then the image's entrypoint starts Sentinel as the redis
# user, which owns the file and the directory its rewrites go through.
set -eu
: "${REDIS_PASSWORD:?}" "${REDIS_SENTINEL_PASSWORD:?}" "${REDIS_SENTINEL_PEER_PASSWORD:?}" "${REDIS_TLS_KEY_PASSWORD:?}"
: "${SENTINEL_ANNOUNCE_HOST:?}" "${REDIS_MASTER_NAME:?}" "${REDIS_PRIMARY_HOST:?}"
# The values go into the config file unquoted: a space would add ACL rules
# to a user, and a newline any directive. So refuse anything but letters
# and digits in a password, and anything but a host name's characters in a
# name.
only() {
	case $2 in
	*[!$1]*) echo "$0: $3 may only contain $4" >&2 && exit 1 ;;
	esac
}
for v in REDIS_PASSWORD REDIS_SENTINEL_PASSWORD REDIS_SENTINEL_PEER_PASSWORD REDIS_TLS_KEY_PASSWORD; do
	eval "only A-Za-z0-9 \"\$$v\" $v 'letters and digits'"
done
for v in SENTINEL_ANNOUNCE_HOST REDIS_MASTER_NAME REDIS_PRIMARY_HOST; do
	eval "only A-Za-z0-9.- \"\$$v\" $v 'letters, digits, dots and hyphens'"
done
# The file holds the passwords.
umask 077
conf=/data/sentinel.conf
# Root writes to and chowns this file, in a volume the redis user can write
# to: never follow a link planted there.
if [ -L "$conf" ] || [ -L /data ]; then
	echo "sentinel.sh: $conf or /data is a symbolic link; refusing to start" >&2
	exit 1
fi
if [ ! -f "$conf" ]; then
	# resolve-hostnames comes before monitor, which names a host.
	# down-after-milliseconds: how long the primary must not answer before
	# the Sentinels start a failover (Redis's default is 30 s).
	cat >"$conf" <<EOF
sentinel resolve-hostnames yes
sentinel announce-hostnames yes
sentinel announce-ip $SENTINEL_ANNOUNCE_HOST
sentinel monitor $REDIS_MASTER_NAME $REDIS_PRIMARY_HOST 6379 2
sentinel down-after-milliseconds $REDIS_MASTER_NAME 5000
sentinel failover-timeout $REDIS_MASTER_NAME 60000
sentinel parallel-syncs $REDIS_MASTER_NAME 1
EOF
fi
sed -i -E -e '/^(user|port|tls-[a-z-]+|requirepass) /d' \
	-e '/^sentinel (auth-user|auth-pass|sentinel-user|sentinel-pass) /d' "$conf"
# tls-replication makes the Sentinel use TLS to the servers and to the other
# Sentinels.
tls=/etc/redis/tls
cat >>"$conf" <<EOF
port 0
tls-port 26379
tls-cert-file $tls/redis.crt
tls-key-file $tls/redis.key
tls-key-file-pass $REDIS_TLS_KEY_PASSWORD
tls-ca-cert-file $tls/ca.pem
tls-auth-clients no
tls-replication yes
sentinel auth-user $REDIS_MASTER_NAME sentinel
sentinel auth-pass $REDIS_MASTER_NAME $REDIS_SENTINEL_PASSWORD
sentinel sentinel-user peer
sentinel sentinel-pass $REDIS_SENTINEL_PEER_PASSWORD
user default reset off
user pulsesync reset on >$REDIS_PASSWORD allchannels +ping +subscribe +psubscribe +unsubscribe +punsubscribe +sentinel|get-master-addr-by-name +sentinel|sentinels +sentinel|replicas
user peer reset on >$REDIS_SENTINEL_PEER_PASSWORD resetchannels &__sentinel__:hello +ping +publish +client|setname +sentinel|is-master-down-by-addr
EOF
chown -h redis:redis /data "$conf"
# umask covers only a new file; sed -i keeps an existing one's mode.
chmod 600 "$conf"
export SKIP_FIX_PERMS=1
exec docker-entrypoint.sh redis-server "$conf" --sentinel
