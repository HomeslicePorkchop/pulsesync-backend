#!/bin/sh
# Starts one of the two Redis servers that Sentinel keeps as a primary and a
# replica (#139; see "Redis failover" in infra/README.md).
#
# The role compose gives (REDIS_REPLICA_OF, empty for the primary) is used
# only on the node's first start. After that the node starts with whatever
# role Sentinel last gave it: Sentinel saves it in /data/redis.conf (CONFIG
# REWRITE). Otherwise a node promoted by a failover would come back from a
# restart as a replica of the node it replaced.
#
# Every other setting this script owns (TLS, the users and their passwords)
# is written to the file again on every start, after deleting whatever a
# rewrite saved of it, so changing a password in infra/.env takes effect on
# the next start. A rewrite saves the users as `user` lines holding their
# password hashes, which would otherwise keep the old passwords working and
# reject the new ones. The settings go in the file, not on the command line,
# so the passwords never show in the process's arguments.
#
# The server holds in plaintext only the passwords it uses itself (#158):
# the replication user's, to log in to the primary when it's a replica, the
# healthcheck's, and its TLS key's. Compose passes them as secrets, in
# /run/secrets, not in the environment. Every user it only checks is defined
# by the SHA-256 hash of its password (`#<hash>`), from the REDIS_*_SHA256
# variables infra/init-env.sh writes to infra/redis-tls/users.env.
#
# Users (see "Redis security" in infra/README.md):
#   pulsesync    the services and tests: data commands, plus INFO (the
#                workers' replica check reads the replication ID) and WAIT.
#                No @admin or @dangerous commands, so it can't reconfigure
#                the server, make it a replica of another, or flush it.
#   replication  the replica copying the primary.
#   sentinel     the Sentinels: the commands Redis's docs list for them.
#   healthcheck  compose's healthcheck: PING only.
#   default      off.
#
# It runs as root, then the image's entrypoint starts Redis as the redis
# user, which must be able to rewrite the file (in the data directory, as
# the rewrite goes through a temporary file next to it). The image's own
# permission fixing would leave the file read-only, so it's skipped.
set -eu
: "${REDIS_ANNOUNCE_HOST:?}"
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

replication_password=$(secret redis_replication_password)
healthcheck_password=$(secret redis_healthcheck_password)
tls_key_password=$(secret redis_tls_key_password)
pulsesync_hash=$(env_hash REDIS_PULSESYNC_SHA256)
replication_hash=$(env_hash REDIS_REPLICATION_SHA256)
sentinel_hash=$(env_hash REDIS_SENTINEL_SHA256)
healthcheck_hash=$(env_hash REDIS_HEALTHCHECK_SHA256)
tls_key_hash=$(env_hash REDIS_TLS_KEY_SHA256)
ca_hash=$(env_hash REDIS_TLS_CA_SHA256)
for u in replication healthcheck tls_key; do
	eval "matches \"\$${u}_password\" \"\$${u}_hash\"" ||
		{ echo "$0: the $u password doesn't match its hash in infra/redis-tls/users.env; run make up" >&2 && exit 1; }
done
# The CA this container mounts must be the one infra/redis-tls/ca.env names:
# certificates replaced on the host since it was created would otherwise
# fail only at the next TLS handshake.
[ "$(sha256sum </etc/redis/tls/ca.pem | cut -d ' ' -f 1)" = "$ca_hash" ] ||
	{ echo "$0: /etc/redis/tls/ca.pem isn't the CA in infra/redis-tls/ca.env; run make down, then make up" >&2 && exit 1; }
only A-Za-z0-9.- "$REDIS_ANNOUNCE_HOST" REDIS_ANNOUNCE_HOST 'letters, digits, dots and hyphens'
[ -z "${REDIS_REPLICA_OF:-}" ] ||
	only A-Za-z0-9.- "$REDIS_REPLICA_OF" REDIS_REPLICA_OF 'letters, digits, dots and hyphens'
# Each server's port (#176): see ports.sh.
. /etc/redis/pulsesync/ports.sh
port=$(own_port "$REDIS_ANNOUNCE_HOST")
# The file holds the passwords this server logs in with.
umask 077
conf=/data/redis.conf
# Root writes to and chowns this file, in a volume the redis user can write
# to: never follow a link planted there.
if [ -L "$conf" ] || [ -L /data ]; then
	echo "node.sh: $conf or /data is a symbolic link; refusing to start" >&2
	exit 1
fi
if [ ! -f "$conf" ]; then
	if [ -n "${REDIS_REPLICA_OF:-}" ]; then
		primary_port=$(port_of "$REDIS_REPLICA_OF")
		echo "replicaof $REDIS_REPLICA_OF $primary_port" >"$conf"
	else
		: >"$conf"
	fi
fi
# requirepass sets the default user's password, which is off. The image's
# entrypoint passes a loadmodule for each of its modules on every start, and
# a rewrite saves them too: loaded twice, Redis refuses to start.
sed -i -E '/^(user|port|tls-[a-z-]+|appendonly|replica-announce-ip|masteruser|masterauth|requirepass|loadmodule) /d' "$conf"
fix_ports "$conf"
# This host's own key and certificate, and the CA (#158).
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
appendonly yes
replica-announce-ip $REDIS_ANNOUNCE_HOST
masteruser replication
masterauth $replication_password
user default reset off
user pulsesync reset on #$pulsesync_hash ~* resetchannels +@all -@admin -@dangerous +info
user replication reset on #$replication_hash +psync +replconf +ping
user sentinel reset on #$sentinel_hash resetchannels &__sentinel__:hello +multi +slaveof +replicaof +ping +exec +subscribe +config|rewrite +role +publish +info +client|setname +client|kill +script|kill
user healthcheck reset on #$healthcheck_hash resetchannels +ping
EOF
chown -h redis:redis /data "$conf"
# umask covers only a new file; sed -i keeps an existing one's mode.
chmod 600 "$conf"
export SKIP_FIX_PERMS=1
exec docker-entrypoint.sh redis-server "$conf"
