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

# Behind a load balancer, which client address Kong uses (#147): Kong takes it
# from KONG_REAL_IP_HEADER, but only on connections from KONG_TRUSTED_IPS.
# All empty (the default), Kong uses the connecting address. Empty settings
# are unset, leaving Kong's defaults.
for v in KONG_TRUSTED_IPS KONG_REAL_IP_HEADER KONG_REAL_IP_RECURSIVE; do
	eval "n=\${$v:-}"
	[ -n "$n" ] || unset "$v"
done
if [ -n "${KONG_TRUSTED_IPS:-}" ]; then
	# Every address a client can connect from must be untrusted, or it could
	# send any IP in the header and dodge the per-IP limits.
	case "$KONG_TRUSTED_IPS" in
	*[!0-9A-Fa-f.:/,]* | ,* | *, | *,,*)
		fail "KONG_TRUSTED_IPS must be a comma-separated list of addresses or CIDR ranges, such as 35.191.0.0/16,130.211.0.0/22"
		;;
	esac
	set -f
	old_ifs=$IFS
	IFS=,
	for a in $KONG_TRUSTED_IPS; do
		printf '%s\n' "$a" | grep -Eqx '([0-9]{1,3}\.){3}[0-9]{1,3}(/[0-9]{1,2})?|[0-9A-Fa-f:]*:[0-9A-Fa-f:]*(/[0-9]{1,3})?' ||
			fail "KONG_TRUSTED_IPS must list addresses or CIDR ranges such as 35.191.0.0/16, got \"$a\""
		# Far wider than any load balancer's ranges (Google's are /16 and
		# /22), and wide enough to take in clients: e.g. 0.0.0.0/1 and
		# 128.0.0.0/1 trust every IPv4 address between them.
		case "$a" in
		*/*)
			least=8
			case "$a" in *:*) least=32 ;; esac
			[ "${a##*/}" -ge "$least" ] ||
				fail "KONG_TRUSTED_IPS ranges must be /$least or narrower, got \"$a\""
			;;
		esac
	done
	IFS=$old_ifs
	set +f
	# Kong's default header, X-Real-IP, is one Google's load balancer passes
	# through from the client unchanged, so the header must be chosen.
	[ -n "${KONG_REAL_IP_HEADER:-}" ] || fail "KONG_REAL_IP_HEADER must be set with KONG_TRUSTED_IPS, e.g. X-Forwarded-For"
	case "$KONG_REAL_IP_HEADER" in
	*[!A-Za-z0-9-]*) fail "KONG_REAL_IP_HEADER must be a header name such as X-Forwarded-For" ;;
	esac
	# Off, Kong takes the header's last address, which behind Google's load
	# balancer is the balancer's own: every client would share one budget.
	[ "${KONG_REAL_IP_RECURSIVE:-}" = on ] || fail "KONG_REAL_IP_RECURSIVE must be on with KONG_TRUSTED_IPS"
elif [ -n "${KONG_REAL_IP_HEADER:-}${KONG_REAL_IP_RECURSIVE:-}" ]; then
	fail "KONG_REAL_IP_HEADER and KONG_REAL_IP_RECURSIVE do nothing without KONG_TRUSTED_IPS"
fi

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
