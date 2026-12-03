#!/bin/sh
# Kong's container entrypoint: renders the kong.yml template with values from
# the environment into /tmp/kong.yml, then starts Kong with it. Kong can't
# read key-auth credentials from environment references, so the keys are
# substituted here and never committed.
set -eu

fail() {
	echo "kong: $*" >&2
	exit 1
}

# Values are checked before substitution, so they can't change the YAML.
case "${SIM_FLEET_API_KEY:-}" in
"" | *[!A-Za-z0-9]*) fail "SIM_FLEET_API_KEY must be set, using only letters and digits" ;;
esac
[ "${#SIM_FLEET_API_KEY}" -ge 32 ] || fail "SIM_FLEET_API_KEY must be at least 32 characters"
case "${INGEST_GATEWAY_KEY:-}" in
"" | *[!A-Za-z0-9]*) fail "INGEST_GATEWAY_KEY must be set, using only letters and digits" ;;
esac
[ "${#INGEST_GATEWAY_KEY}" -ge 32 ] || fail "INGEST_GATEWAY_KEY must be at least 32 characters"
for v in SIM_FLEET_RATE_LIMIT API_RATE_LIMIT API_LIVE_RATE_LIMIT; do
	eval "n=\${$v:-}"
	case "$n" in
	"" | *[!0-9]* | 0*) fail "$v must be a positive whole number of requests" ;;
	esac
done

# DASHBOARD_ORIGINS is a comma-separated list of origins such as
# http://localhost:5173, rendered as a quoted YAML list.
# Checked as a whole first: only origin characters and single commas between
# entries, so no newline or quote can reach the YAML.
case "${DASHBOARD_ORIGINS:-}" in
*[!A-Za-z0-9.:/,-]* | ,* | *, | *,,*)
	fail "DASHBOARD_ORIGINS must be a comma-separated list of origins such as http://localhost:5173"
	;;
esac
origins=""
count=0
# No globbing, so an origin such as * is checked as written.
set -f
old_ifs=$IFS
IFS=,
for o in ${DASHBOARD_ORIGINS:-}; do
	printf '%s\n' "$o" | grep -Eqx 'https?://[A-Za-z0-9.-]+(:[0-9]{1,5})?' ||
		fail "DASHBOARD_ORIGINS must list origins such as http://localhost:5173, got \"$o\""
	origins="${origins:+$origins, }\"$o\""
	count=$((count + 1))
done
IFS=$old_ifs
set +f
[ "$count" -gt 0 ] || fail "DASHBOARD_ORIGINS must list at least one origin"
# With a single plain origin, Kong's cors plugin sends it to every caller
# instead of matching the request's Origin; listing it twice makes Kong match.
if [ "$count" -eq 1 ]; then
	origins="$origins, $origins"
fi
export DASHBOARD_ORIGINS_YAML="$origins"

umask 077
awk '{
	gsub(/\$\{SIM_FLEET_API_KEY\}/, ENVIRON["SIM_FLEET_API_KEY"])
	gsub(/\$\{INGEST_GATEWAY_KEY\}/, ENVIRON["INGEST_GATEWAY_KEY"])
	gsub(/\$\{SIM_FLEET_RATE_LIMIT\}/, ENVIRON["SIM_FLEET_RATE_LIMIT"])
	gsub(/\$\{API_RATE_LIMIT\}/, ENVIRON["API_RATE_LIMIT"])
	gsub(/\$\{API_LIVE_RATE_LIMIT\}/, ENVIRON["API_LIVE_RATE_LIMIT"])
	gsub(/\$\{DASHBOARD_ORIGINS\}/, ENVIRON["DASHBOARD_ORIGINS_YAML"])
	print
}' /kong/kong.yml >/tmp/kong.yml
if grep -q '\${' /tmp/kong.yml; then
	fail "kong.yml has a \${...} placeholder that render.sh doesn't fill in"
fi

export KONG_DECLARATIVE_CONFIG=/tmp/kong.yml
exec /docker-entrypoint.sh kong docker-start
