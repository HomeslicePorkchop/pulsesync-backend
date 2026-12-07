#!/bin/sh
# Creates infra/.env from .env.example if it doesn't exist, replacing each
# "generate" placeholder with a random value. An existing file is kept, its
# permissions are tightened, and any generated setting added to .env.example
# since it was created is appended with a new random value. Then creates the
# TLS certificates for Kafka in kafka-tls/ (#79), for Redis in redis-tls/
# (#139) and for TimescaleDB in pg-tls/ (#167) if they're missing or about to
# expire.
#
# The data volumes remember the credentials and Kafka cluster ID they were
# created with, so if you delete .env, wipe the volumes too (see README.md).
set -eu
cd "$(dirname "$0")"
# 32 characters: LOG_HASH_KEY, SIM_FLEET_API_KEY and INGEST_GATEWAY_KEY require
# at least that many.
secret() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c 32; }
# KRaft cluster IDs are 16 random bytes, base64url-encoded without padding.
cluster_id() { head -c 16 /dev/urandom | base64 | tr '+/' '-_' | tr -d '='; }
setting() { sed -n "s/^[[:space:]]*\(export[[:space:]]\{1,\}\)\{0,1\}$1[[:space:]]*=//p" .env | tail -n 1; }

# compose_value KEY prints KEY's value as compose takes it (#177): from the
# shell if it's set there, even to empty; otherwise from the last line
# setting it in .env, read as compose reads one (`export`, `=` or `:`,
# spaces, quotes, a trailing comment, a Windows line ending), as the
# Makefile's env_setting does.
compose_value() {
	eval "shell_set=\${$1+x} shell_value=\${$1:-}"
	if [ -n "$shell_set" ]; then
		printf '%s' "$shell_value"
	elif [ -f .env ]; then
		env_file_value "$1"
	fi
}
env_file_value() {
	tr -d '\r' <.env | sed -nE "s/^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*[=:][[:space:]]*//p" | tail -n 1 |
		sed -E "s/^\"([^\"]*)\".*/\1/;t;s/^'([^']*)'.*/\1/;t;s/[[:space:]]#.*//;s/[[:space:]]+$//"
}

# What kind of deployment this is (#177): dev, a developer's machine (the
# default), or shared, which refuses settings only safe on one. A value set
# in the shell that differs from .env's is refused, as one of the two would
# be silently ignored by whatever reads the other.
pulsesync_env=$(compose_value PULSESYNC_ENV)
if [ -n "${PULSESYNC_ENV+x}" ] && [ -f .env ]; then
	file_env=$(env_file_value PULSESYNC_ENV)
	if [ -n "$file_env" ] && [ "$file_env" != "$PULSESYNC_ENV" ]; then
		echo "init-env.sh: PULSESYNC_ENV is \"$PULSESYNC_ENV\" in your shell but \"$file_env\" in infra/.env; set it in one place (unset PULSESYNC_ENV)" >&2
		exit 1
	fi
fi
pulsesync_env=${pulsesync_env:-dev}
case $pulsesync_env in
dev | shared) ;;
*)
	echo "init-env.sh: PULSESYNC_ENV must be dev or shared, not \"$pulsesync_env\"" >&2
	exit 1
	;;
esac
# generated KEY: whether KEY gets a generated value. In a shared deployment,
# never the integration tests' Kafka password, as that user can write forged
# telemetry and alerts (#103), nor Kafka UI's, which doesn't run there.
generated() {
	[ "$pulsesync_env" != shared ] && return 0
	case $1 in KAFKA_TESTS_PASSWORD | KAFKA_UI_PASSWORD) return 1 ;; esac
}

if [ -f .env ]; then
	chmod 600 .env
	# Never the Kafka cluster ID: a new one would no longer match the data volume.
	while IFS= read -r line; do
		case "$line" in
		*=generate)
			key=${line%=*}
			generated "$key" || continue
			# Also recognise `export KEY=` and leading spaces, which compose
			# accepts, so an existing value is never shadowed by a new one.
			if ! grep -Eq "^[[:space:]]*(export[[:space:]]+)?$key[[:space:]]*=" .env; then
				# Don't join the new line onto a last line with no newline.
				[ -z "$(tail -c 1 .env)" ] || echo >>.env
				printf '%s=%s\n' "$key" "$(secret)" >>.env
				echo "Added a generated $key to infra/.env."
			fi
			;;
		esac
	done <.env.example
else
	(
		umask 077
		# Write to a temp file and rename, so an interrupted run never leaves a
		# truncated .env behind.
		# dash doesn't run EXIT traps when killed by a signal, so trap those too.
		trap 'rm -f .env.tmp' EXIT
		trap 'rm -f .env.tmp; exit 130' INT TERM HUP
		while IFS= read -r line; do
			case "$line" in
			*=generate-kafka) echo "${line%=*}=$(cluster_id)" ;;
			*=generate)
				if generated "${line%=*}"; then
					echo "${line%=*}=$(secret)"
				else
					echo "${line%=*}="
				fi
				;;
			PULSESYNC_ENV=*) echo "PULSESYNC_ENV=$pulsesync_env" ;;
			*) echo "$line" ;;
			esac
		done <.env.example >.env.tmp
		mv .env.tmp .env
	)
	echo "Created infra/.env with generated credentials."
fi

# A shared deployment refuses the integration tests' Kafka user, which can
# write forged telemetry and alerts, and Kafka UI's, which can read every
# topic (#177): here, so `make up` stops before Kafka starts, as well as in
# kafka-init.
# Elsewhere Kafka UI's user is created, so it needs a password: an empty one
# (as a .env switched back from shared has) would remove the user and leave
# the UI unable to log in.
if [ "$pulsesync_env" = dev ] && [ -z "$(compose_value KAFKA_UI_PASSWORD)" ]; then
	echo "init-env.sh: KAFKA_UI_PASSWORD is empty; Kafka UI's Kafka user needs one where PULSESYNC_ENV is dev. Delete its line from infra/.env and run make up again to generate one." >&2
	exit 1
fi
if [ "$pulsesync_env" = shared ]; then
	for key in KAFKA_TESTS_PASSWORD KAFKA_UI_PASSWORD; do
		if [ -n "$(compose_value "$key")" ]; then
			echo "init-env.sh: PULSESYNC_ENV is shared, so $key must be empty (in infra/.env and in your shell): its Kafka user is for a developer's machine only. Set $key= in infra/.env; kafka-init then removes the user." >&2
			exit 1
		fi
	done
fi

# TLS certificates, for Kafka (#79) and for Redis and its Sentinels (#139,
# #158): in each directory, a CA (ca.pem), which clients trust, the servers'
# certificates signed by it, and the names they were made for (sans). The
# CA's key is deleted once the certificates are signed, so nothing else can
# be signed with it; to renew, delete the directory and re-run. The servers'
# keys are encrypted with a password from .env, so the files can be readable
# by the server's uid in the container. They're also replaced once a
# certificate expires within 30 days, its names aren't the ones asked for,
# or a key doesn't open with the key password in .env (it was changed).
#
# Kafka's kafka.pem holds the encrypted key and the one certificate its three
# nodes share. Each Redis host has its own key and certificate (#158), with
# a copy of the CA, in <dir>/<host>/: ca.pem, redis.crt and redis.key, as
# Redis reads them. Each container mounts only its own directory.
# names prints the comma-separated names in $1 one per line, sorted, without
# spaces, quotes or a Windows line ending's CR, so two lists compare equal
# however they're written.
names() { printf '%s\n' "$1" | tr -d " \"'\r" | tr , '\n' | sed '/^$/d' | LC_ALL=C sort -u; }
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'rm -rf "$tmp"; exit 130' INT TERM HUP
renewed=

# certs DIR NAME CN NODE_SANS SANS_SETTING DEFAULT_SANS KEY_PASSWORD_SETTING [HOSTS PUBLISHED]
#
# NODE_SANS, the servers' own names, are always included (#137): they reach
# each other by them, so a certificate without them stops them connecting.
# SANS_SETTING adds the names clients use; DEFAULT_SANS matches
# .env.example's, for a .env created before it was added.
#
# With HOSTS (space-separated), each host gets its own key and certificate
# in DIR/<host>/, for its name under pulsesync.internal (NODE_SANS is then
# unused). Only the hosts in PUBLISHED, the ones clients reach by other
# names, also get SANS_SETTING's: any host's key passes for every name in
# its certificate, so a host that isn't published mustn't hold those names.
# DIR/sans then records each host's names, prefixed with the host.
certs() {
	dir=$1 name=$2 cn=$3 hosts=${8:-} published=${9:-}
	extra=$(setting "$5" | tr -d " \"'\r")
	extra=${extra:-$6}
	sans=$4,$extra
	if [ -n "$hosts" ]; then
		sans=
		for h in $hosts; do
			hs=DNS:$h.pulsesync.internal
			case " $published " in *" $h "*) hs=$hs,$extra ;; esac
			sans=$sans$(printf '%s\n' "$hs" | tr , '\n' | sed "s|^|$h/|" | tr '\n' ,)
		done
		sans=${sans%,}
	fi
	if [ -n "$hosts" ]; then
		files=
		for h in $hosts; do files="$files $dir/$h/$name.crt $dir/$h/$name.key"; done
	elif [ "$name" = kafka ]; then
		files=$dir/kafka.pem
	else
		files=$dir/$name.crt
	fi
	renew=
	if [ -f "$dir/ca.pem" ]; then
		missing= stale=
		for f in $files; do [ -f "$f" ] || missing=$f; done
		# A run interrupted while moving the new files in can leave a host's
		# copy of the CA different from DIR/ca.pem, which the services trust.
		for h in $hosts; do cmp -s "$dir/$h/ca.pem" "$dir/ca.pem" || stale=$dir/$h/ca.pem; done
		if [ -n "$missing" ]; then
			# A file was deleted, or the directory is from before #158 (one
			# certificate for all of the Redis hosts).
			echo "infra/$missing is missing; replacing the TLS certificates in infra/$dir/."
		elif [ -n "$stale" ]; then
			echo "infra/$stale isn't infra/$dir/ca.pem; replacing the TLS certificates in infra/$dir/."
		else
			command -v openssl >/dev/null || return 0
			# The names are compared with the list the certificates were made
			# from, not parsed out of them, as openssl versions print them
			# differently (an IPv6 address in full, for one). A certificate
			# from before the list was kept has none, so it's replaced once.
			expiring=
			for f in $files; do
				case $f in *.key) continue ;; esac
				openssl x509 -checkend 2592000 -noout -in "$f" >/dev/null 2>&1 || expiring=$f
			done
			# The keys must open with the password in .env: changed there,
			# they're re-made with it.
			locked=
			TLS_KEY_PASSWORD=$(setting "$7")
			export TLS_KEY_PASSWORD
			for f in $files; do
				case $f in *.crt) continue ;; esac
				openssl pkey -in "$f" -passin env:TLS_KEY_PASSWORD -noout 2>/dev/null || locked=$f
			done
			unset TLS_KEY_PASSWORD
			if [ -n "$locked" ]; then
				echo "infra/$locked doesn't open with $7 from infra/.env; replacing the TLS certificates in infra/$dir/."
			elif [ -n "$expiring" ]; then
				echo "The TLS certificate infra/$expiring expires within 30 days (or can't be read); replacing the ones in infra/$dir/."
			elif [ "$(names "$(cat "$dir/sans" 2>/dev/null)")" != "$(names "$sans")" ]; then
				echo "The TLS certificates in infra/$dir/ aren't for the names $sans; replacing them."
			else
				return 0
			fi
		fi
		renew=1
	fi
	command -v openssl >/dev/null || {
		echo "init-env.sh: openssl is needed to create the TLS certificates in infra/$dir/" >&2
		exit 1
	}
	TLS_KEY_PASSWORD=$(setting "$7")
	if [ -z "$TLS_KEY_PASSWORD" ]; then
		echo "init-env.sh: $7 must be set in infra/.env" >&2
		exit 1
	fi
	export TLS_KEY_PASSWORD
	rm -rf "${tmp:?}"/*
	(
		umask 077
		openssl req -x509 -newkey rsa:3072 -nodes -days 825 -subj "/CN=PulseSync $cn CA" \
			-keyout "$tmp/ca.key" -out "$tmp/ca.pem" 2>/dev/null
		# sign OUT CN SANS: an encrypted key OUT.key and a certificate OUT.crt.
		sign() {
			openssl req -new -newkey rsa:3072 -nodes -subj "/CN=$2" \
				-keyout "$1.plain" -out "$1.csr" 2>/dev/null
			printf '%s\n' "subjectAltName=$3" "basicConstraints=critical,CA:FALSE" \
				"keyUsage=critical,digitalSignature,keyEncipherment" "extendedKeyUsage=serverAuth,clientAuth" >"$1.ext"
			openssl x509 -req -days 825 -in "$1.csr" -CA "$tmp/ca.pem" -CAkey "$tmp/ca.key" \
				-set_serial "0x$(openssl rand -hex 16)" -extfile "$1.ext" -out "$1.crt" 2>/dev/null
			openssl pkcs8 -topk8 -v2 aes-256-cbc -in "$1.plain" -passout env:TLS_KEY_PASSWORD -out "$1.key"
			rm -f "$1.plain" "$1.csr" "$1.ext"
		}
		if [ -n "$hosts" ]; then
			for h in $hosts; do
				mkdir "$tmp/$h"
				hs=DNS:$h.pulsesync.internal
				case " $published " in *" $h "*) hs=$hs,$extra ;; esac
				sign "$tmp/$h/$name" "$h.pulsesync.internal" "$hs"
				cp "$tmp/ca.pem" "$tmp/$h/ca.pem"
			done
		else
			sign "$tmp/server" "$name" "$sans"
		fi
	)
	unset TLS_KEY_PASSWORD
	mkdir -p "$dir"
	printf '%s\n' "$sans" >"$tmp/sans"
	# Readable by the containers' users: ca.pem is public and the keys are encrypted.
	chmod 644 "$tmp/ca.pem" "$tmp/sans"
	if [ -n "$hosts" ]; then
		for h in $hosts; do
			chmod 644 "$tmp/$h"/*
			chmod 755 "$tmp/$h"
			rm -rf "${dir:?}/$h"
			mv "$tmp/$h" "$dir/$h"
		done
		# The key and certificate all the hosts shared before #158.
		rm -f "$dir/$name.key" "$dir/$name.crt"
	elif [ "$name" = kafka ]; then
		cat "$tmp/server.key" "$tmp/server.crt" >"$tmp/out"
		chmod 644 "$tmp/out"
		mv "$tmp/out" "$dir/kafka.pem"
	else
		chmod 644 "$tmp/server.crt" "$tmp/server.key"
		mv "$tmp/server.key" "$dir/$name.key"
		mv "$tmp/server.crt" "$dir/$name.crt"
	fi
	mv "$tmp/ca.pem" "$dir/ca.pem"
	mv "$tmp/sans" "$dir/sans"
	echo "Created TLS certificates in infra/$dir/."
	[ -z "$renew" ] || renewed="$renewed $dir"
}

# The SHA-256 hashes of the Redis users' passwords (#158), which the servers
# and Sentinels check logins against (`user ... #<hash>`), so a container
# holds in plaintext only the passwords it logs in with itself, which compose
# gives it as secrets. Also the TLS key password's hash, which the scripts
# check their key password against. Rewritten on every run, so a changed
# password takes effect: every Redis container loads the whole file, so a
# changed hash makes `make up` recreate all of them (compose doesn't
# recreate a container for a changed secret).
#
# The hash must be of exactly what compose passes on, and the TLS keys are
# encrypted with the value as written in .env, so quotes and Windows line
# endings, which compose strips, are refused. Compose also takes a variable
# set in the shell over infra/.env, so one that's set and differs is
# refused. Values must be letters and digits, as the scripts write them into
# config files unquoted, and at least 24 of them: the hashes are visible to
# anyone who can run `docker inspect`, and a short password could be found
# from its hash.
redis_secret_hash() {
	v=$(setting "$1")
	# Refused rather than stripped, as compose strips them but not every
	# reader of .env does: the keys are encrypted with the line as written.
	case $v in
	*"$(printf '\r')"*)
		# printf, not echo: dash's echo would turn the \r into a carriage return.
		printf '%s\n' "init-env.sh: infra/.env has Windows line endings; convert it (e.g. sed -i 's/\\r\$//' infra/.env)" >&2
		exit 1
		;;
	*\"* | *\'*)
		echo "init-env.sh: $1 in infra/.env is quoted; write it without quotes" >&2
		exit 1
		;;
	*" #"* | *"	#"*)
		echo "init-env.sh: $1 in infra/.env has a comment after it; put the comment on a line of its own" >&2
		exit 1
		;;
	"" | *[!A-Za-z0-9]*)
		echo "init-env.sh: $1 in infra/.env must be letters and digits only" >&2
		exit 1
		;;
	esac
	if [ ${#v} -lt 24 ]; then
		echo "init-env.sh: $1 in infra/.env must be at least 24 characters (it's hashed where docker inspect shows it)" >&2
		exit 1
	fi
	eval "shell_set=\${$1+x} shell_value=\${$1:-}"
	if [ -n "$shell_set" ] && [ "$shell_value" != "$v" ]; then
		echo "init-env.sh: $1 is set in your shell and differs from infra/.env; compose would use the shell's. Unset it (unset $1)" >&2
		exit 1
	fi
	command -v openssl >/dev/null || {
		echo "init-env.sh: openssl is needed to hash the passwords" >&2
		exit 1
	}
	printf '%s' "$v" | openssl dgst -sha256 -r | cut -d ' ' -f 1
}
# Each assignment on its own, so set -e stops here if one fails. Before the
# certificates, whose keys are encrypted with REDIS_TLS_KEY_PASSWORD.
h_pulsesync=$(redis_secret_hash REDIS_PASSWORD)
h_replication=$(redis_secret_hash REDIS_REPLICATION_PASSWORD)
h_sentinel=$(redis_secret_hash REDIS_SENTINEL_PASSWORD)
h_peer=$(redis_secret_hash REDIS_SENTINEL_PEER_PASSWORD)
h_healthcheck=$(redis_secret_hash REDIS_HEALTHCHECK_PASSWORD)
h_tls_key=$(redis_secret_hash REDIS_TLS_KEY_PASSWORD)
# Kafka's admin password, checked the same way: it's written into the
# brokers' login settings unquoted, and its hash goes in infra/.env (below),
# where the nodes set it, so a changed password recreates them (#177).
h_kafka_admin=$(redis_secret_hash KAFKA_ADMIN_PASSWORD)
certs kafka-tls kafka Kafka DNS:kafka-1,DNS:kafka-2,DNS:kafka-3 \
	KAFKA_TLS_SANS DNS:localhost,IP:127.0.0.1 KAFKA_TLS_KEY_PASSWORD
# A key and certificate per Redis server and Sentinel (#158). Only the two
# servers are published (on the host's ports), so only they get
# REDIS_TLS_SANS's names.
certs redis-tls redis Redis "" REDIS_TLS_SANS DNS:localhost,IP:127.0.0.1 REDIS_TLS_KEY_PASSWORD \
	"redis redis-replica redis-sentinel-1 redis-sentinel-2 redis-sentinel-3" "redis redis-replica"
# A key and certificate per TimescaleDB node (#167). Both are published, so
# both get POSTGRES_TLS_SANS's names. The key's password is checked as the
# Redis ones are: the keys are encrypted with it as written here, and compose
# gives the nodes it (as a secret) as it reads it, so the two must agree.
_pg_tls_key_hash=$(redis_secret_hash POSTGRES_TLS_KEY_PASSWORD)
certs pg-tls postgres TimescaleDB "" POSTGRES_TLS_SANS DNS:localhost,IP:127.0.0.1 POSTGRES_TLS_KEY_PASSWORD \
	"timescaledb-1 timescaledb-2" "timescaledb-1 timescaledb-2"

# The hash of the CA's file, in its own file, which the Redis servers and
# Sentinels load (the services get it from infra/.env, below), so new
# certificates make `make up` recreate them all. A container keeps the files
# it was started with, even once they're replaced on the host, and a
# restarted one could then no longer mount its directory.
h_ca=$(openssl dgst -sha256 -r <redis-tls/ca.pem | cut -d ' ' -f 1)
(
	umask 077
	printf '%s\n' \
		"# Written by infra/init-env.sh from infra/.env on every run; don't edit (#158)." \
		"REDIS_PULSESYNC_SHA256=$h_pulsesync" \
		"REDIS_REPLICATION_SHA256=$h_replication" \
		"REDIS_SENTINEL_SHA256=$h_sentinel" \
		"REDIS_PEER_SHA256=$h_peer" \
		"REDIS_HEALTHCHECK_SHA256=$h_healthcheck" \
		"REDIS_TLS_KEY_SHA256=$h_tls_key" >"$tmp/users.env"
	printf '%s\n' \
		"# Written by infra/init-env.sh on every run; don't edit (#158)." \
		"REDIS_TLS_CA_SHA256=$h_ca" >"$tmp/ca.env"
)
chmod 644 "$tmp/ca.env"
mv "$tmp/users.env" redis-tls/users.env
mv "$tmp/ca.env" redis-tls/ca.env

# The TimescaleDB CA (#167), alone in pg-tls/ca/, which the services mount
# as a directory, so they see a new one when they next start (a mounted
# file would stay the one they started with). Staged in that directory, so
# the rename that puts it in place can't leave a half-written file.
mkdir -p pg-tls/ca
cp pg-tls/ca.pem pg-tls/ca/.ca.pem.tmp
chmod 644 pg-tls/ca/.ca.pem.tmp
mv pg-tls/ca/.ca.pem.tmp pg-tls/ca/ca.pem
# The hash file the services loaded before (#167), in a pg-tls/ from before.
rm -f pg-tls/ca.env

# The CAs' hashes, in infra/.env, which compose reads for interpolation: the
# services, and the TimescaleDB nodes, set them in their environment
# (${REDIS_TLS_CA_SHA256}, ${POSTGRES_TLS_CA_SHA256}), so new certificates
# change their configuration and `make up` recreates them, and a container
# never keeps trusting a CA that's been replaced. Not as an env_file, as the
# Redis containers load ca.env: compose before 5.5 leaves env_file out of
# `config --hash` (docker/compose#14002), so infra/redeploy.sh would take
# every copy of a service with one for out of date (#167). Rewritten on
# every run; the lines are init-env.sh's, not to be edited.
h_pg_ca=$(openssl dgst -sha256 -r <pg-tls/ca.pem | cut -d ' ' -f 1)
# Compose takes a variable set in the shell over infra/.env, so an exported
# hash (from `set -a; . infra/.env`, say) would keep containers on a CA
# that's since been replaced: refuse one that differs.
for kv in "REDIS_TLS_CA_SHA256=$h_ca" "POSTGRES_TLS_CA_SHA256=$h_pg_ca" "KAFKA_ADMIN_PASSWORD_SHA256=$h_kafka_admin"; do
	k=${kv%%=*}
	eval "shell_set=\${$k+x} shell_value=\${$k:-}"
	if [ -n "$shell_set" ] && [ "$shell_value" != "${kv#*=}" ]; then
		echo "init-env.sh: $k is set in your shell and isn't its current value; compose would use the shell's. Unset it (unset $k)" >&2
		exit 1
	fi
done
# Written next to .env and renamed over it, so it's never half-written: a
# rename within one filesystem is atomic, unlike a move from $tmp, which may
# be on another.
(
	umask 077
	# dash doesn't run EXIT traps when killed by a signal, so trap those too.
	trap 'rm -f .env.tmp' EXIT
	trap 'rm -f .env.tmp; exit 130' INT TERM HUP
	# grep exits 1 when it selects no line (an .env holding only these), 2 on
	# an error, which must stop this rather than lose the rest of .env.
	{ grep -Ev '^[[:space:]]*(export[[:space:]]+)?((REDIS|POSTGRES)_TLS_CA|KAFKA_ADMIN_PASSWORD)_SHA256[[:space:]]*[=:]|^# The CAs. hashes, set by init-env.sh|^# The CAs. and Kafka admin.s password.s hashes, set by init-env.sh' .env || [ $? -eq 1 ]; } >.env.tmp
	# Don't join the new lines onto a last line with no newline.
	[ ! -s .env.tmp ] || [ -z "$(tail -c 1 .env.tmp)" ] || echo >>.env.tmp
	printf '%s\n' \
		"# The CAs' and Kafka admin's password's hashes, set by init-env.sh on every run (#167, #177); don't edit." \
		"REDIS_TLS_CA_SHA256=$h_ca" \
		"POSTGRES_TLS_CA_SHA256=$h_pg_ca" \
		"KAFKA_ADMIN_PASSWORD_SHA256=$h_kafka_admin" >>.env.tmp
	if cmp -s .env.tmp .env; then
		rm -f .env.tmp
	else
		mv .env.tmp .env
	fi
)

# A running server still serves the old certificate, which the new CA doesn't
# trust, so stop here rather than let `make up` fail on a healthcheck.
if [ -n "$renewed" ]; then
	echo "init-env.sh: the TLS certificates in$renewed were replaced. Run \`make down\`, then \`make up\` again." >&2
	exit 1
fi
