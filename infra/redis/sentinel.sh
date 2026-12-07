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
# The Sentinel holds in plaintext only the passwords it uses itself (#158):
# the servers' sentinel user's, the peer user's (it logs in to the other
# Sentinels as peer), the healthcheck's, and its TLS key's. Compose passes
# them as secrets, in /run/secrets, not in the environment. Every user it
# only checks is defined by the SHA-256 hash of its password (`#<hash>`),
# from the REDIS_*_SHA256 variables infra/init-env.sh writes to
# infra/redis-tls/users.env.
#
# Users on the Sentinel (see "Redis security" in infra/README.md):
#   pulsesync    the services: only asking which server is the primary and
#                hearing about failovers. It can't repoint, reset or
#                reconfigure the Sentinel.
#   peer         the other Sentinels (sentinel-user/sentinel-pass): only
#                what Sentinels send each other (PING, the hello messages,
#                and the vote on whether the primary is down).
#   healthcheck  compose's healthcheck: PING only.
#   default      off.
# The Sentinel logs in to the Redis servers as their sentinel user.
#
# It runs as root, then the image's entrypoint starts Sentinel as the redis
# user, which owns the file and the directory its rewrites go through.
set -eu
: "${SENTINEL_ANNOUNCE_HOST:?}" "${REDIS_MASTER_NAME:?}" "${REDIS_PRIMARY_HOST:?}"
# The values go into the config file unquoted: a space would add ACL rules
# to a user, and a newline any directive. So refuse anything but letters
# and digits in a password, anything but a hash's lowercase hex in a hash,
# and anything but a host name's characters in a name.
only() {
	case $2 in
	"" | *[!$1]*) echo "$0: $3 may only contain $4" >&2 && exit 1 ;;
	esac
}
# secret NAME prints the compose secret NAME, which must be letters and digits.
secret() {
	[ -f "/run/secrets/$1" ] || { echo "$0: secret $1 is missing" >&2 && exit 1; }
	s=$(cat "/run/secrets/$1")
	only A-Za-z0-9 "$s" "secret $1" 'letters and digits'
	printf '%s' "$s"
}
# env_hash NAME prints the variable NAME, which must be a SHA-256 hash.
env_hash() {
	eval "h=\${$1:-}"
	only 0-9a-f "$h" "$1" 'lowercase hex (run make up, which writes it)'
	[ ${#h} -eq 64 ] || { echo "$0: $1 isn't a SHA-256 hash (run make up, which writes it)" >&2 && exit 1; }
	printf '%s' "$h"
}
# matches PASSWORD HASH: whether HASH is PASSWORD's, so a password and the
# hash it's checked against can't drift apart unnoticed.
matches() { [ "$(printf '%s' "$1" | sha256sum | cut -d ' ' -f 1)" = "$2" ]; }

sentinel_password=$(secret redis_sentinel_password)
peer_password=$(secret redis_sentinel_peer_password)
healthcheck_password=$(secret redis_healthcheck_password)
tls_key_password=$(secret redis_tls_key_password)
pulsesync_hash=$(env_hash REDIS_PULSESYNC_SHA256)
peer_hash=$(env_hash REDIS_PEER_SHA256)
healthcheck_hash=$(env_hash REDIS_HEALTHCHECK_SHA256)
# The servers check the sentinel user's password against this hash.
sentinel_hash=$(env_hash REDIS_SENTINEL_SHA256)
tls_key_hash=$(env_hash REDIS_TLS_KEY_SHA256)
ca_hash=$(env_hash REDIS_TLS_CA_SHA256)
for u in sentinel peer healthcheck tls_key; do
	eval "matches \"\$${u}_password\" \"\$${u}_hash\"" ||
		{ echo "$0: the $u password doesn't match its hash in infra/redis-tls/users.env; run make up" >&2 && exit 1; }
done
# The CA this container mounts must be the one infra/redis-tls/ca.env names:
# certificates replaced on the host since it was created would otherwise
# fail only at the next TLS handshake.
[ "$(sha256sum </etc/redis/tls/ca.pem | cut -d ' ' -f 1)" = "$ca_hash" ] ||
	{ echo "$0: /etc/redis/tls/ca.pem isn't the CA in infra/redis-tls/ca.env; run make down, then make up" >&2 && exit 1; }
for v in SENTINEL_ANNOUNCE_HOST REDIS_MASTER_NAME REDIS_PRIMARY_HOST; do
	eval "only A-Za-z0-9.- \"\$$v\" $v 'letters, digits, dots and hyphens'"
done
# Each Sentinel's and server's port (#176): see ports.sh.
. /etc/redis/pulsesync/ports.sh
port=$(own_port "$SENTINEL_ANNOUNCE_HOST")
primary_port=$(port_of "$REDIS_PRIMARY_HOST")
# The file holds the passwords this Sentinel logs in with.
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
sentinel monitor $REDIS_MASTER_NAME $REDIS_PRIMARY_HOST $primary_port 2
sentinel down-after-milliseconds $REDIS_MASTER_NAME 5000
sentinel failover-timeout $REDIS_MASTER_NAME 60000
sentinel parallel-syncs $REDIS_MASTER_NAME 1
EOF
fi
sed -i -E -e '/^(user|port|tls-[a-z-]+|requirepass) /d' \
	-e '/^sentinel (auth-user|auth-pass|sentinel-user|sentinel-pass) /d' "$conf"
fix_ports "$conf"
# tls-replication makes the Sentinel use TLS to the servers and to the other
# Sentinels. This host's own key and certificate, and the CA (#158).
tls=/etc/redis/tls
cat >>"$conf" <<EOF
port 0
tls-port $port
tls-cert-file $tls/redis.crt
tls-key-file $tls/redis.key
tls-key-file-pass $tls_key_password
tls-ca-cert-file $tls/ca.pem
tls-auth-clients no
tls-replication yes
sentinel auth-user $REDIS_MASTER_NAME sentinel
sentinel auth-pass $REDIS_MASTER_NAME $sentinel_password
sentinel sentinel-user peer
sentinel sentinel-pass $peer_password
user default reset off
user pulsesync reset on #$pulsesync_hash allchannels +ping +subscribe +psubscribe +unsubscribe +punsubscribe +sentinel|get-master-addr-by-name +sentinel|sentinels +sentinel|replicas
user peer reset on #$peer_hash resetchannels &__sentinel__:hello +ping +publish +client|setname +sentinel|is-master-down-by-addr
user healthcheck reset on #$healthcheck_hash resetchannels +ping
EOF
chown -h redis:redis /data "$conf"
# umask covers only a new file; sed -i keeps an existing one's mode.
chmod 600 "$conf"
export SKIP_FIX_PERMS=1
exec docker-entrypoint.sh redis-server "$conf" --sentinel
