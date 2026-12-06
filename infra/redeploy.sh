#!/bin/sh
# Replaces the copies of the given services one at a time, so a service never
# has none running (#161): `make redeploy`, and `make up`'s last step for
# Kong. Compose itself (`docker compose up`) recreates every copy of a
# changed service at once, and its deploy.update_config is Swarm-only.
#
#   infra/redeploy.sh [service...]   default: the app services, then Kong
#
# For each service, in the order given, each copy that's out of date (its
# compose config or its image isn't the current one; every copy with
# REDEPLOY_FORCE=1) is replaced in turn:
#   1. start one more copy from the current config (compose up --scale N+1
#      --no-recreate, which leaves the existing copies alone);
#   2. wait for it to be healthy, then REDEPLOY_SETTLE seconds more, for
#      Kong (its DNS answers last up to 10 s) or lb (every 5 s) to start
#      sending it requests;
#   3. stop the old copy, which drains as it does for any stop (ingest keeps
#      serving for INGEST_DRAIN until Kong has taken it out; the consumers
#      leave their groups), and remove it.
# If a new copy can't be started or doesn't turn healthy within
# REDEPLOY_HEALTHY_TIMEOUT seconds, it's removed and the script stops,
# leaving the old copies running.
#
# Files mounted from infra/ (Kong's kong.yml, say) aren't part of the config
# hash: after editing one, use REDEPLOY_FORCE=1.
#
# Images aren't built here: `make redeploy` builds them first (unless
# UP_BUILD has --no-build). The compose file is COMPOSE_FILE (default
# infra/docker-compose.yml, as for `make up`); its directory's .env names
# the project.
set -eu

: "${REDEPLOY_SETTLE:=15}"
: "${REDEPLOY_HEALTHY_TIMEOUT:=180}"
: "${REDEPLOY_FORCE:=}"
compose_file=${COMPOSE_FILE:-$(dirname "$0")/docker-compose.yml}
for v in REDEPLOY_SETTLE REDEPLOY_HEALTHY_TIMEOUT; do
	eval "x=\$$v"
	case $x in "" | *[!0-9]*) echo "$0: $v must be a whole number of seconds" >&2 && exit 2 ;; esac
done
case $REDEPLOY_FORCE in
"" | 1) ;;
*) echo "$0: REDEPLOY_FORCE must be 1 (replace every copy) or empty, not \"$REDEPLOY_FORCE\"" >&2 && exit 2 ;;
esac

# The app profile, so its services and Kong's dependencies on them resolve.
# Quiet, so the output is this script's lines; errors still show.
dc() { docker compose -f "$compose_file" --profile app --progress quiet "$@"; }

# Only the services compose runs two copies of (#138). Any other (lb,
# Kafka, the databases) has one, often with a published port a second copy
# couldn't bind: those are make up's.
replicated="ingest persist workers alerts api kong"
services=${*:-$replicated}
for s in $services; do
	case " $replicated " in
	*" $s "*) ;;
	*) echo "$0: $s isn't one of the services this replaces: $replicated" >&2 && exit 2 ;;
	esac
done

# ids SERVICE: the service's containers, running or not, oldest first.
ids() { dc ps -a -q "$1" | xargs -r docker inspect --format '{{.Created}} {{.Id}}' | sort | cut -d ' ' -f 2; }

# health ID: the container's health status, or its state if it has no check.
health() { docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$1"; }

# wait_healthy ID: 0 once it's healthy, 1 if it turns unhealthy or exits,
# or isn't healthy within REDEPLOY_HEALTHY_TIMEOUT.
wait_healthy() {
	end=$(($(date +%s) + REDEPLOY_HEALTHY_TIMEOUT))
	while [ "$(date +%s)" -lt "$end" ]; do
		case $(health "$1") in
		healthy) return 0 ;;
		unhealthy | exited | dead) return 1 ;;
		esac
		sleep 2
	done
	return 1
}

name() { docker inspect --format '{{.Name}}' "$1" | sed 's|^/||'; }

for s in $services; do
	want_hash=$(dc config --hash "$s" | awk '{print $2}')
	old=
	for id in $(ids "$s"); do
		hash=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.config-hash"}}' "$id")
		# A copy is also out of date if its image name now names another
		# image, as after a rebuild under the same tag. (A changed name
		# changes the config hash.)
		img=$(docker inspect --format '{{.Image}}' "$id")
		now=$(docker image inspect --format '{{.Id}}' "$(docker inspect --format '{{.Config.Image}}' "$id")" 2>/dev/null || true)
		if [ "$REDEPLOY_FORCE" = 1 ] || [ "$hash" != "$want_hash" ] || { [ -n "$now" ] && [ "$img" != "$now" ]; }; then
			old="$old $id"
		fi
	done
	if [ -z "$(ids "$s")" ]; then
		# Nothing running to keep serving: start it as compose would.
		echo "$s: no copies yet; starting them"
		dc up -d --no-deps --no-build --wait --wait-timeout "$REDEPLOY_HEALTHY_TIMEOUT" "$s"
		continue
	fi
	if [ -z "$old" ]; then
		echo "$s: up to date"
		continue
	fi
	for id in $old; do
		before=$(ids "$s")
		n=$(printf '%s\n' "$before" | grep -c .)
		if ! dc up -d --no-deps --no-build --no-recreate --scale "$s=$((n + 1))" "$s"; then
			# A copy compose created but couldn't start would otherwise be
			# taken for a current one next time.
			for c in $(ids "$s" | grep -vxF "$before" || true); do
				docker rm -f "$c" >/dev/null
			done
			echo "$0: $s: starting a new copy failed; removed it, with $(name "$id") still running" >&2
			exit 1
		fi
		new=$(ids "$s" | grep -vxF "$before" | head -n 1 || true)
		if [ -z "$new" ]; then
			echo "$0: $s: compose started no new copy" >&2
			exit 1
		fi
		echo "$s: started $(name "$new") to replace $(name "$id")"
		if ! wait_healthy "$new"; then
			echo "$0: $s: $(name "$new") isn't healthy ($(health "$new")); removing it and stopping, with $(name "$id") still running" >&2
			docker logs --tail 20 "$new" >&2 || true
			docker rm -f "$new" >/dev/null
			exit 1
		fi
		sleep "$REDEPLOY_SETTLE"
		# docker stop waits for the container's stop_grace_period, as
		# compose does.
		docker stop "$id" >/dev/null
		docker rm "$id" >/dev/null
		echo "$s: replaced"
	done
done
