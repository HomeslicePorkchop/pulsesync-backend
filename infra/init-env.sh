#!/bin/sh
# Creates infra/.env from .env.example if it doesn't exist, replacing each
# "generate" placeholder with a random value. An existing file is kept (only
# its permissions are tightened).
#
# The data volumes remember the credentials and Kafka cluster ID they were
# created with, so if you delete .env, wipe the volumes too (see README.md).
set -eu
cd "$(dirname "$0")"
if [ -f .env ]; then
	chmod 600 .env
	exit 0
fi

# 32 characters: LOG_HASH_KEY requires at least that many.
secret() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c 32; }
# KRaft cluster IDs are 16 random bytes, base64url-encoded without padding.
cluster_id() { head -c 16 /dev/urandom | base64 | tr '+/' '-_' | tr -d '='; }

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
