#!/bin/sh
# Alertmanager's container entrypoint: writes the Discord webhook URL and the
# dead man's switch's URL where alertmanager.yml reads them, then starts
# Alertmanager. Each comes from its variable, or the file its _FILE variable
# names. One that's unset is routed to no receiver (#110).
set -eu

fail() {
	echo "alertmanager: $*" >&2
	exit 1
}

# setting NAME prints NAME's value, or the contents of the file NAME_FILE
# names, without a trailing newline or CR, refusing more than one line.
setting() {
	eval "value=\${$1:-} file=\${$1_FILE:-}"
	if [ -n "$file" ]; then
		[ -z "$value" ] || fail "set $1 or $1_FILE, not both"
		# Command substitution drops trailing newlines; a file saved on
		# Windows may also end in a CR.
		value=$(cat "$file") || fail "can't read $1_FILE (it must be readable by uid 65534)"
		value=${value%"$(printf '\r')"}
		[ -n "$value" ] || fail "$1_FILE names an empty file"
	fi
	case "$value" in
	*"
"*) fail "$1 must be a single line" ;;
	esac
	printf '%s' "$value"
}

umask 077
mkdir -p /tmp/alertmanager
config=/tmp/alertmanager/alertmanager.yml
cp /etc/alertmanager/pulsesync/alertmanager.yml "$config"

# route NAME URL_FILE VALUE PATTERN writes VALUE to URL_FILE if it's set (it
# must match PATTERN), or else routes receiver NAME's alerts to none. URLs are
# never logged.
route() {
	if [ -z "$3" ]; then
		sed -i "s/^\( *\)receiver: $1\$/\1receiver: none/" "$config"
		! grep -q "receiver: $1\$" "$config" || fail "couldn't route receiver $1 to none"
		return 1
	fi
	printf '%s\n' "$3" | grep -Eqx "$4" || return 2
	printf '%s\n' "$3" >"/tmp/alertmanager/$2" || fail "couldn't write /tmp/alertmanager/$2"
}

discord=$(setting ALERTMANAGER_DISCORD_WEBHOOK_URL)
route discord discord-webhook-url "$discord" \
	'https://((ptb|canary)\.)?(discord|discordapp)\.com/api/(v[0-9]+/)?webhooks/[0-9]+/[A-Za-z0-9_-]+(\?thread_id=[0-9]+)?' || case $? in
1) echo "alertmanager: no ALERTMANAGER_DISCORD_WEBHOOK_URL set; alerts show only in Grafana" >&2 ;;
*) fail "ALERTMANAGER_DISCORD_WEBHOOK_URL must be a Discord webhook URL, https://discord.com/api/webhooks/<id>/<token>" ;;
esac

watchdog=$(setting ALERTMANAGER_WATCHDOG_URL)
route watchdog watchdog-url "$watchdog" 'https://[A-Za-z0-9.-]+(:[0-9]{1,5})?(/[A-Za-z0-9._~/-]*)?' || case $? in
1) echo "alertmanager: no ALERTMANAGER_WATCHDOG_URL set; nothing will notice if alerting stops" >&2 ;;
*) fail "ALERTMANAGER_WATCHDOG_URL must be an https URL with no query, such as https://hc-ping.com/<uuid>" ;;
esac

exec /bin/alertmanager --config.file="$config" "$@"
