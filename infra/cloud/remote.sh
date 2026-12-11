#!/bin/sh
# Run as root on a VM by up.sh (#180), from the commit it copied there
# (/opt/pulsesync), so the VM runs the same scripts as the machine that
# started cloud-up. Not for running by hand, though it's safe to re-run.
#
#   remote.sh data DATA_IP IMAGE_REPO COMMIT LB_IP APP_1_IP APP_2_IP DASHBOARD_HOSTS
#       On the data VM: create infra/.env as a shared deployment if it's
#       missing (generating the passwords and CAs here, and only here), set
#       the deployment's settings in it, start the data part, register the
#       experiments' simulated devices (#179), then write the
#       app VMs' settings and the three CAs to ~SUDO_USER/pulsesync-app/,
#       readable only by that user, for up.sh to copy to the app VMs.
#   remote.sh app DATA_IP APP_IP PEER_IP
#       On an app VM: take the settings and CAs up.sh copied to
#       ~SUDO_USER/pulsesync-app/, add the VM's addresses and the other app
#       VM's (PEER_IP, whose ingest and API its Kong falls back to, #198),
#       and start the app part.
set -eu
cd "$(dirname "$0")/../.."
die() {
	echo "remote.sh: $*" >&2
	exit 1
}
[ "$(id -u)" = 0 ] || die "run as root (sudo)"
user=${SUDO_USER:-}
[ -n "$user" ] && [ "$user" != root ] || die "run with sudo from the account up.sh logs in as"
home=$(getent passwd "$user" | cut -d: -f6)
incoming=$home/pulsesync-app

# set_env KEY VALUE sets KEY in infra/.env: replaces every line setting it,
# or adds one. Values are checked by the callers' patterns, so they need no quoting.
set_env() {
	if grep -Eq "^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*[=:]" infra/.env; then
		sed -i -E "s|^[[:space:]]*(export[[:space:]]+)?$1[[:space:]]*[=:].*|$1=$2|" infra/.env
	else
		[ -z "$(tail -c 1 infra/.env)" ] || echo >>infra/.env
		printf '%s=%s\n' "$1" "$2" >>infra/.env
	fi
}
ip_ok() { echo "$1" | grep -Eqx '10\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}'; }

case "${1:-}" in
data)
	[ $# -eq 8 ] || die "usage: remote.sh data DATA_IP IMAGE_REPO COMMIT LB_IP APP_1_IP APP_2_IP DASHBOARD_HOSTS"
	data_ip=$2 repo=$3 commit=$4 lb_ip=$5 app_1_ip=$6 app_2_ip=$7 dashboard_hosts=$8
	# As layout.sh checks it: case for the whole value, then its shape.
	case $dashboard_hosts in *[!a-z0-9.,-]* | "") die "bad DASHBOARD_HOSTS \"$dashboard_hosts\"" ;; esac
	echo "$dashboard_hosts" | grep -Eqx '[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+(,[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+)*' ||
		die "bad DASHBOARD_HOSTS \"$dashboard_hosts\""
	ip_ok "$data_ip" || die "DATA_IP \"$data_ip\" isn't a 10.x address"
	ip_ok "$app_1_ip" || die "APP_1_IP \"$app_1_ip\" isn't a 10.x address"
	ip_ok "$app_2_ip" || die "APP_2_IP \"$app_2_ip\" isn't a 10.x address"
	echo "$repo" | grep -Eqx '[a-z0-9.-]+-docker\.pkg\.dev/[a-z0-9-]+/[a-z0-9-]+' || die "bad IMAGE_REPO \"$repo\""
	echo "$commit" | grep -Eqx '[0-9a-f]{40}' || die "bad COMMIT \"$commit\""
	echo "$lb_ip" | grep -Eqx '[0-9]{1,3}(\.[0-9]{1,3}){3}' || die "bad LB_IP \"$lb_ip\""
	if [ ! -f infra/.env ]; then
		PULSESYNC_ENV=shared sh infra/init-env.sh
	fi
	set_env PULSESYNC_ENV shared
	set_env DATA_BIND_IP "$data_ip"
	# The app VMs, which its Prometheus scrapes as app-1 and app-2 (#178).
	set_env APP_1_IP "$app_1_ip"
	set_env APP_2_IP "$app_2_ip"
	set_env PULSESYNC_IMAGE_REPO "$repo"
	set_env PULSESYNC_IMAGE_TAG "$commit"
	set_env PULSESYNC_PULL_POLICY always
	# The app VMs' settings live here too, as app-env.sh copies them from
	# this .env. Kong takes the client's address from X-Forwarded-For,
	# trusting only Google's load balancer (its proxies and its forwarding
	# rule's address; infra/README.md, "Behind a load balancer"). The alert
	# service uses the VM's service account for FCM (#146).
	set_env KONG_TRUSTED_IPS "35.191.0.0/16,130.211.0.0/22,$lb_ip/32"
	set_env KONG_REAL_IP_HEADER X-Forwarded-For
	set_env KONG_REAL_IP_RECURSIVE on
	set_env FCM_CREDENTIALS adc
	# The load balancer's backend and firewall rule are for Kong on 8000.
	set_env KONG_PROXY_HOST_PORT 8000
	# The hosted dashboard (pulsesync-dashboard#45), and only it: Kong lets
	# it call the API (CORS) and the API lets it open the live feed (#179).
	# With the scheme in both: the API's WebSocket library matches a pattern
	# with :// against the Origin's scheme and host, so a plain-HTTP page on
	# those hosts is refused too.
	origins=
	for h in $(echo "$dashboard_hosts" | tr , ' '); do origins="$origins,https://$h"; done
	set_env DASHBOARD_ORIGINS "${origins#,}"
	set_env API_LIVE_ORIGINS "${origins#,}"
	# The benchmarks' read-only Kafka user, for pulsesync-sim-bench's alert
	# recorder on the sim VM (pulsesync-sim-bench#9): generated once, here,
	# and kept, as the other passwords are. Allowed where PULSESYNC_ENV is
	# shared (#177); it can read the alerts topic only.
	# Read as compose reads it (export, = or :, quotes, a trailing comment),
	# so a hand-edited KAFKA_BENCH_PASSWORD="" counts as empty too.
	bench=$(tr -d '\r' <infra/.env | sed -nE 's/^[[:space:]]*(export[[:space:]]+)?KAFKA_BENCH_PASSWORD[[:space:]]*[=:][[:space:]]*//p' | tail -n 1 |
		sed -E "s/^\"([^\"]*)\".*/\1/;t;s/^'([^']*)'.*/\1/;t;s/^#.*//;s/[[:space:]]#.*//;s/[[:space:]]+$//")
	if [ -z "$bench" ]; then
		set_env KAFKA_BENCH_PASSWORD "$(LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c 32)"
	fi
	make up PART=data UP_BUILD=--no-build
	# The devices pulsesync-sim-bench's run.sh sends as, besides the default
	# sim ones make up registers: eval (5,000) and, for runs split over two
	# simulator processes, evalb (2,500), in 4 wards each (#179). Safe to
	# re-run: existing devices are kept.
	make seed-sim PART=data SIM_PREFIX=eval SIM_DEVICES=5000 SIM_WARDS=4
	make seed-sim PART=data SIM_PREFIX=evalb SIM_DEVICES=2500 SIM_WARDS=4

	rm -rf "$incoming"
	mkdir -m 700 "$incoming"
	sh infra/app-env.sh "$incoming/app.env"
	cp infra/kafka-tls/ca.pem "$incoming/kafka-ca.pem"
	cp infra/redis-tls/ca.pem "$incoming/redis-ca.pem"
	cp infra/pg-tls/ca/ca.pem "$incoming/pg-ca.pem"
	chown -R "$user" "$incoming"
	;;
app)
	[ $# -eq 4 ] || die "usage: remote.sh app DATA_IP APP_IP PEER_IP"
	data_ip=$2 app_ip=$3 peer_ip=$4
	if ! ip_ok "$data_ip" || ! ip_ok "$app_ip" || ! ip_ok "$peer_ip"; then die "DATA_IP, APP_IP and PEER_IP must be 10.x addresses"; fi
	[ "$peer_ip" != "$app_ip" ] || die "PEER_IP must be the other app VM's address, not this one's"
	for f in app.env kafka-ca.pem redis-ca.pem pg-ca.pem; do
		[ -f "$incoming/$f" ] && [ ! -L "$incoming/$f" ] || die "$incoming/$f is missing (up.sh copies it)"
	done
	(
		umask 077
		cp "$incoming/app.env" infra/.env
	)
	chmod 600 infra/.env
	set_env DATA_HOST_IP "$data_ip"
	set_env APP_BIND_IP "$app_ip"
	set_env APP_PEER_IP "$peer_ip"
	mkdir -p infra/kafka-tls infra/redis-tls infra/pg-tls/ca
	install -m 644 "$incoming/kafka-ca.pem" infra/kafka-tls/ca.pem
	install -m 644 "$incoming/redis-ca.pem" infra/redis-tls/ca.pem
	install -m 644 "$incoming/pg-ca.pem" infra/pg-tls/ca/ca.pem
	rm -rf "$incoming"
	make up PART=app UP_BUILD=--no-build
	;;
*) die "usage: remote.sh data DATA_IP IMAGE_REPO COMMIT LB_IP APP_1_IP APP_2_IP DASHBOARD_HOSTS | app DATA_IP APP_IP PEER_IP" ;;
esac
