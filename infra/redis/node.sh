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
# Users (see "Redis security" in infra/README.md):
#   pulsesync    the services and tests: data commands, plus INFO (the
#                workers' replica check reads the replication ID) and WAIT.
#                No @admin or @dangerous commands, so it can't reconfigure
#                the server, make it a replica of another, or flush it.
#   replication  the replica copying the primary.
#   sentinel     the Sentinels: the commands Redis's docs list for them.
#   default      off.
#
# It runs as root, then the image's entrypoint starts Redis as the redis
# user, which must be able to rewrite the file (in the data directory, as
# the rewrite goes through a temporary file next to it). The image's own
# permission fixing would leave the file read-only, so it's skipped.
set -eu
: "${REDIS_PASSWORD:?}" "${REDIS_REPLICATION_PASSWORD:?}" "${REDIS_SENTINEL_PASSWORD:?}"
: "${REDIS_TLS_KEY_PASSWORD:?}" "${REDIS_ANNOUNCE_HOST:?}"
# The values go into the config file unquoted: a space would add ACL rules
# to a user, and a newline any directive. So refuse anything but letters
# and digits in a password, and anything but a host name's characters in a
# name.
only() {
	case $2 in
	*[!$1]*) echo "$0: $3 may only contain $4" >&2 && exit 1 ;;
	esac
}
for v in REDIS_PASSWORD REDIS_REPLICATION_PASSWORD REDIS_SENTINEL_PASSWORD REDIS_TLS_KEY_PASSWORD; do
	eval "only A-Za-z0-9 \"\$$v\" $v 'letters and digits'"
done
only A-Za-z0-9.- "$REDIS_ANNOUNCE_HOST" REDIS_ANNOUNCE_HOST 'letters, digits, dots and hyphens'
only A-Za-z0-9.- "${REDIS_REPLICA_OF:-}" REDIS_REPLICA_OF 'letters, digits, dots and hyphens'
# The file holds the passwords.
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
		echo "replicaof $REDIS_REPLICA_OF 6379" >"$conf"
	else
		: >"$conf"
	fi
fi
# requirepass sets the default user's password, which is off. The image's
# entrypoint passes a loadmodule for each of its modules on every start, and
# a rewrite saves them too: loaded twice, Redis refuses to start.
sed -i -E '/^(user|port|tls-[a-z-]+|appendonly|replica-announce-ip|masteruser|masterauth|requirepass|loadmodule) /d' "$conf"
tls=/etc/redis/tls
cat >>"$conf" <<EOF
port 0
tls-port 6379
tls-cert-file $tls/redis.crt
tls-key-file $tls/redis.key
tls-key-file-pass $REDIS_TLS_KEY_PASSWORD
tls-ca-cert-file $tls/ca.pem
tls-auth-clients no
tls-replication yes
appendonly yes
replica-announce-ip $REDIS_ANNOUNCE_HOST
masteruser replication
masterauth $REDIS_REPLICATION_PASSWORD
user default reset off
user pulsesync reset on >$REDIS_PASSWORD ~* resetchannels +@all -@admin -@dangerous +info
user replication reset on >$REDIS_REPLICATION_PASSWORD +psync +replconf +ping
user sentinel reset on >$REDIS_SENTINEL_PASSWORD resetchannels &__sentinel__:hello +multi +slaveof +replicaof +ping +exec +subscribe +config|rewrite +role +publish +info +client|setname +client|kill +script|kill
EOF
chown -h redis:redis /data "$conf"
# umask covers only a new file; sed -i keeps an existing one's mode.
chmod 600 "$conf"
export SKIP_FIX_PERMS=1
exec docker-entrypoint.sh redis-server "$conf"
