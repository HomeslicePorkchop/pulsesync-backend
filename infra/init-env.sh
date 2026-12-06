#!/bin/sh
# Creates infra/.env from .env.example if it doesn't exist, replacing each
# "generate" placeholder with a random value. An existing file is kept, its
# permissions are tightened, and any generated setting added to .env.example
# since it was created is appended with a new random value. Then creates
# Kafka's TLS certificates in kafka-tls/ if they're missing or about to expire
# (#79).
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

# Kafka's TLS certificates: a CA (ca.pem), which clients trust, and the
# brokers' certificate and key signed by it (kafka.pem), shared by the three
# nodes, with the names it was made for (sans). The CA's key is deleted once
# the certificate is signed, so nothing else can be signed with it; to renew,
# delete kafka-tls/ and re-run. The key is encrypted with
# KAFKA_TLS_KEY_PASSWORD, so the file can be readable by the brokers' uid in
# the containers. They're also replaced once the certificate expires within 30
# days, or its names aren't the ones below.
setting() { sed -n "s/^[[:space:]]*\(export[[:space:]]\{1,\}\)\{0,1\}$1[[:space:]]*=//p" .env | tail -n 1; }
# names prints the comma-separated names in $1 one per line, sorted, without
# spaces, quotes or a Windows line ending's CR, so two lists compare equal
# however they're written.
names() { printf '%s\n' "$1" | tr -d " \"'\r" | tr , '\n' | sed '/^$/d' | LC_ALL=C sort -u; }
# The nodes' own names are always included (#137): they reach each other by
# them, so a certificate without them stops the cluster forming.
# KAFKA_TLS_SANS adds the names clients use; the default matches
# .env.example's, for a .env created before it was added.
sans=$(setting KAFKA_TLS_SANS | tr -d " \"'\r")
sans=DNS:kafka-1,DNS:kafka-2,DNS:kafka-3,${sans:-DNS:localhost,IP:127.0.0.1}
renew=
if [ -f kafka-tls/ca.pem ] && [ -f kafka-tls/kafka.pem ]; then
	command -v openssl >/dev/null || exit 0
	# The names are compared with the list the certificate was made from,
	# not parsed out of it, as openssl versions print them differently (an
	# IPv6 address in full, for one). A certificate from before the list was
	# kept has none, so it's replaced once.
	if ! openssl x509 -checkend 2592000 -noout -in kafka-tls/kafka.pem >/dev/null 2>&1; then
		echo "Kafka's TLS certificate in infra/kafka-tls/ expires within 30 days (or can't be read); replacing it."
	elif [ "$(names "$(cat kafka-tls/sans 2>/dev/null)")" != "$(names "$sans")" ]; then
		echo "Kafka's TLS certificate in infra/kafka-tls/ isn't for the names $sans; replacing it."
	else
		exit 0
	fi
	renew=1
fi
command -v openssl >/dev/null || {
	echo "init-env.sh: openssl is needed to create Kafka's TLS certificates" >&2
	exit 1
}
KAFKA_TLS_KEY_PASSWORD=$(setting KAFKA_TLS_KEY_PASSWORD)
if [ -z "$KAFKA_TLS_KEY_PASSWORD" ]; then
	echo "init-env.sh: KAFKA_TLS_KEY_PASSWORD must be set in infra/.env" >&2
	exit 1
fi
export KAFKA_TLS_KEY_PASSWORD
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'rm -rf "$tmp"; exit 130' INT TERM HUP
(
	umask 077
	openssl req -x509 -newkey rsa:3072 -nodes -days 825 -subj "/CN=PulseSync Kafka CA" \
		-keyout "$tmp/ca.key" -out "$tmp/ca.pem" 2>/dev/null
	openssl req -new -newkey rsa:3072 -nodes -subj "/CN=kafka" \
		-keyout "$tmp/kafka.key" -out "$tmp/kafka.csr" 2>/dev/null
	printf '%s\n' "subjectAltName=$sans" "basicConstraints=critical,CA:FALSE" \
		"keyUsage=critical,digitalSignature,keyEncipherment" "extendedKeyUsage=serverAuth,clientAuth" >"$tmp/ext"
	openssl x509 -req -days 825 -in "$tmp/kafka.csr" -CA "$tmp/ca.pem" -CAkey "$tmp/ca.key" \
		-set_serial "0x$(openssl rand -hex 16)" -extfile "$tmp/ext" -out "$tmp/kafka.crt" 2>/dev/null
	openssl pkcs8 -topk8 -v2 aes-256-cbc -in "$tmp/kafka.key" -passout env:KAFKA_TLS_KEY_PASSWORD -out "$tmp/kafka.key.enc"
	cat "$tmp/kafka.key.enc" "$tmp/kafka.crt" >"$tmp/kafka.pem"
)
mkdir -p kafka-tls
printf '%s\n' "$sans" >"$tmp/sans"
# Readable by the containers' users: ca.pem is public and kafka.pem's key is encrypted.
chmod 644 "$tmp/ca.pem" "$tmp/kafka.pem" "$tmp/sans"
mv "$tmp/ca.pem" kafka-tls/ca.pem
mv "$tmp/kafka.pem" kafka-tls/kafka.pem
mv "$tmp/sans" kafka-tls/sans
echo "Created Kafka's TLS certificates in infra/kafka-tls/."
# Running brokers still serve the old certificate, which the new CA doesn't
# trust, so stop here rather than let `make up` fail on Kafka's healthcheck.
if [ -n "$renew" ]; then
	echo "init-env.sh: Kafka's TLS certificates were replaced. Run \`make down\`, then \`make up\` again." >&2
	exit 1
fi
