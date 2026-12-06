#!/bin/sh
# Creates infra/.env from .env.example if it doesn't exist, replacing each
# "generate" placeholder with a random value. An existing file is kept, its
# permissions are tightened, and any generated setting added to .env.example
# since it was created is appended with a new random value. Then creates the
# TLS certificates for Kafka in kafka-tls/ (#79) and for Redis in redis-tls/
# (#139) if they're missing or about to expire.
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

if [ -f .env ]; then
	chmod 600 .env
	# Never the Kafka cluster ID: a new one would no longer match the data volume.
	while IFS= read -r line; do
		case "$line" in
		*=generate)
			key=${line%=*}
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
			*=generate) echo "${line%=*}=$(secret)" ;;
			*) echo "$line" ;;
			esac
		done <.env.example >.env.tmp
		mv .env.tmp .env
	)
	echo "Created infra/.env with generated credentials."
fi

# TLS certificates, for Kafka (#79) and for Redis and its Sentinels (#139):
# in each directory, a CA (ca.pem), which clients trust, the server's
# certificate signed by it, and the names it was made for (sans). The CA's
# key is deleted once the server's certificate is signed, so nothing else
# can be signed with it; to renew, delete the directory and re-run. The
# server's key is encrypted with a password from .env, so the file can be
# readable by the server's uid in the container. They're also replaced once
# the server's certificate expires within 30 days, or its names aren't the
# ones asked for.
#
# Kafka's kafka.pem holds the encrypted key and the certificate. Redis's are
# separate files, redis.key and redis.crt, as Redis reads them.
setting() { sed -n "s/^[[:space:]]*\(export[[:space:]]\{1,\}\)\{0,1\}$1[[:space:]]*=//p" .env | tail -n 1; }
# names prints the comma-separated names in $1 one per line, sorted, without
# spaces, quotes or a Windows line ending's CR, so two lists compare equal
# however they're written.
names() { printf '%s\n' "$1" | tr -d " \"'\r" | tr , '\n' | sed '/^$/d' | LC_ALL=C sort -u; }
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'rm -rf "$tmp"; exit 130' INT TERM HUP
renewed=

# certs DIR NAME CN NODE_SANS SANS_SETTING DEFAULT_SANS KEY_PASSWORD_SETTING
#
# NODE_SANS, the servers' own names, are always included (#137): they reach
# each other by them, so a certificate without them stops them connecting.
# SANS_SETTING adds the names clients use; DEFAULT_SANS matches
# .env.example's, for a .env created before it was added.
certs() {
	dir=$1 name=$2 cn=$3
	cert=$dir/$name.crt
	[ "$name" = kafka ] && cert=$dir/kafka.pem
	sans=$(setting "$5" | tr -d " \"'\r")
	sans=$4,${sans:-$6}
	renew=
	if [ -f "$dir/ca.pem" ] && [ -f "$cert" ]; then
		command -v openssl >/dev/null || return 0
		# The names are compared with the list the certificate was made
		# from, not parsed out of it, as openssl versions print them
		# differently (an IPv6 address in full, for one). A certificate
		# from before the list was kept has none, so it's replaced once.
		if ! openssl x509 -checkend 2592000 -noout -in "$cert" >/dev/null 2>&1; then
			echo "The TLS certificate in infra/$dir/ expires within 30 days (or can't be read); replacing it."
		elif [ "$(names "$(cat "$dir/sans" 2>/dev/null)")" != "$(names "$sans")" ]; then
			echo "The TLS certificate in infra/$dir/ isn't for the names $sans; replacing it."
		else
			return 0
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
		openssl req -new -newkey rsa:3072 -nodes -subj "/CN=$name" \
			-keyout "$tmp/server.key" -out "$tmp/server.csr" 2>/dev/null
		printf '%s\n' "subjectAltName=$sans" "basicConstraints=critical,CA:FALSE" \
			"keyUsage=critical,digitalSignature,keyEncipherment" "extendedKeyUsage=serverAuth,clientAuth" >"$tmp/ext"
		openssl x509 -req -days 825 -in "$tmp/server.csr" -CA "$tmp/ca.pem" -CAkey "$tmp/ca.key" \
			-set_serial "0x$(openssl rand -hex 16)" -extfile "$tmp/ext" -out "$tmp/server.crt" 2>/dev/null
		openssl pkcs8 -topk8 -v2 aes-256-cbc -in "$tmp/server.key" -passout env:TLS_KEY_PASSWORD -out "$tmp/server.key.enc"
	)
	unset TLS_KEY_PASSWORD
	mkdir -p "$dir"
	printf '%s\n' "$sans" >"$tmp/sans"
	# Readable by the containers' users: ca.pem is public and the key is encrypted.
	if [ "$name" = kafka ]; then
		cat "$tmp/server.key.enc" "$tmp/server.crt" >"$tmp/out"
		chmod 644 "$tmp/ca.pem" "$tmp/out" "$tmp/sans"
		mv "$tmp/out" "$dir/kafka.pem"
	else
		chmod 644 "$tmp/ca.pem" "$tmp/server.crt" "$tmp/server.key.enc" "$tmp/sans"
		mv "$tmp/server.key.enc" "$dir/$name.key"
		mv "$tmp/server.crt" "$dir/$name.crt"
	fi
	mv "$tmp/ca.pem" "$dir/ca.pem"
	mv "$tmp/sans" "$dir/sans"
	echo "Created TLS certificates in infra/$dir/."
	[ -z "$renew" ] || renewed="$renewed $dir"
}

certs kafka-tls kafka Kafka DNS:kafka-1,DNS:kafka-2,DNS:kafka-3 \
	KAFKA_TLS_SANS DNS:localhost,IP:127.0.0.1 KAFKA_TLS_KEY_PASSWORD
# One certificate for both Redis servers and the three Sentinels.
certs redis-tls redis Redis \
	DNS:redis.pulsesync.internal,DNS:redis-replica.pulsesync.internal,DNS:redis-sentinel-1.pulsesync.internal,DNS:redis-sentinel-2.pulsesync.internal,DNS:redis-sentinel-3.pulsesync.internal \
	REDIS_TLS_SANS DNS:localhost,IP:127.0.0.1 REDIS_TLS_KEY_PASSWORD

# A running server still serves the old certificate, which the new CA doesn't
# trust, so stop here rather than let `make up` fail on a healthcheck.
if [ -n "$renewed" ]; then
	echo "init-env.sh: the TLS certificates in$renewed were replaced. Run \`make down\`, then \`make up\` again." >&2
	exit 1
fi
