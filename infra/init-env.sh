#!/bin/sh
# Creates infra/.env from .env.example if it doesn't exist, replacing each
# "generate" placeholder with a random value. An existing file is kept, its
# permissions are tightened, and any generated setting added to .env.example
# since it was created is appended with a new random value.
#
# The data volumes remember the credentials and Kafka cluster ID they were
# created with, so if you delete .env, wipe the volumes too (see README.md).
set -eu
cd "$(dirname "$0")"
# 32 characters: LOG_HASH_KEY and SIM_FLEET_API_KEY require at least that many.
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
	exit 0
fi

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
echo "Created infra/.env with generated credentials."
