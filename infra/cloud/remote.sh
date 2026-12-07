#!/bin/sh
# Run as root on a VM by up.sh (#180), from the commit it copied there
# (/opt/pulsesync), so the VM runs the same scripts as the machine that
# started cloud-up. Not for running by hand, though it's safe to re-run.
#
#   remote.sh data DATA_IP IMAGE_REPO COMMIT LB_IP APP_1_IP APP_2_IP
#       On the data VM: create infra/.env as a shared deployment if it's
#       missing (generating the passwords and CAs here, and only here), set
#       the deployment's settings in it, start the data part, then write the
#       app VMs' settings and the three CAs to ~SUDO_USER/pulsesync-app/,
#       readable only by that user, for up.sh to copy to the app VMs.
#   remote.sh app DATA_IP APP_IP
#       On an app VM: take the settings and CAs up.sh copied to
#       ~SUDO_USER/pulsesync-app/, add the VM's addresses, and start the app
#       part.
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
	[ $# -eq 7 ] || die "usage: remote.sh data DATA_IP IMAGE_REPO COMMIT LB_IP APP_1_IP APP_2_IP"
	data_ip=$2 repo=$3 commit=$4 lb_ip=$5 app_1_ip=$6 app_2_ip=$7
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
	make up PART=data UP_BUILD=--no-build

	rm -rf "$incoming"
	mkdir -m 700 "$incoming"
	sh infra/app-env.sh "$incoming/app.env"
	cp infra/kafka-tls/ca.pem "$incoming/kafka-ca.pem"
	cp infra/redis-tls/ca.pem "$incoming/redis-ca.pem"
	cp infra/pg-tls/ca/ca.pem "$incoming/pg-ca.pem"
	chown -R "$user" "$incoming"
	;;
app)
	[ $# -eq 3 ] || die "usage: remote.sh app DATA_IP APP_IP"
	data_ip=$2 app_ip=$3
	if ! ip_ok "$data_ip" || ! ip_ok "$app_ip"; then die "DATA_IP and APP_IP must be 10.x addresses"; fi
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
	mkdir -p infra/kafka-tls infra/redis-tls infra/pg-tls/ca
	install -m 644 "$incoming/kafka-ca.pem" infra/kafka-tls/ca.pem
	install -m 644 "$incoming/redis-ca.pem" infra/redis-tls/ca.pem
	install -m 644 "$incoming/pg-ca.pem" infra/pg-tls/ca/ca.pem
	rm -rf "$incoming"
	make up PART=app UP_BUILD=--no-build
	;;
*) die "usage: remote.sh data DATA_IP IMAGE_REPO COMMIT LB_IP | app DATA_IP APP_IP" ;;
esac
