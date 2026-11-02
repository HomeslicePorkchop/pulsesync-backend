#!/bin/sh
# Kong's container entrypoint: renders the kong.yml template with values from
# the environment into /tmp/kong.yml, then starts Kong with it. Kong can't
# read key-auth credentials from environment references, so the key is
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
case "${SIM_FLEET_RATE_LIMIT:-}" in
"" | *[!0-9]* | 0*) fail "SIM_FLEET_RATE_LIMIT must be a positive whole number of requests per second" ;;
esac

umask 077
awk '{
	gsub(/\$\{SIM_FLEET_API_KEY\}/, ENVIRON["SIM_FLEET_API_KEY"])
	gsub(/\$\{SIM_FLEET_RATE_LIMIT\}/, ENVIRON["SIM_FLEET_RATE_LIMIT"])
	print
}' /kong/kong.yml >/tmp/kong.yml
if grep -q '\${' /tmp/kong.yml; then
	fail "kong.yml has a \${...} placeholder that render.sh doesn't fill in"
fi

export KONG_DECLARATIVE_CONFIG=/tmp/kong.yml
exec /docker-entrypoint.sh kong docker-start
