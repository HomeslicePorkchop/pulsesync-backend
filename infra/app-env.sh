#!/bin/sh
# Writes an app VM's infra/.env (#176): `sh infra/app-env.sh OUT` copies from
# this checkout's infra/.env (the data VM's) only the settings the app part
# uses: those compose.app.yml and compose.app-vm.yml name, and the project
# name. None of the data tier's secrets are among them, which `make up
# PART=app` checks (check-app-vm.sh). OUT is created readable only by you,
# and never through an existing file or link. Left out, as they're the app
# VM's own: DATA_HOST_IP, APP_BIND_IP and APP_PEER_IP, which you add to it, and
# FCM_CREDENTIALS_FILE, a path on this host (copy the key over and set it,
# or use FCM_CREDENTIALS=adc with the VM's service account, #146).
set -eu
[ $# -eq 1 ] || { echo "usage: $0 OUT" >&2 && exit 2; }
out=$1
[ ! -e "$out" ] || { echo "$0: $out exists; remove it first" >&2 && exit 2; }
here=$(dirname "$0")
[ -f "$here/.env" ] || { echo "$0: $here/.env is missing: run make up PART=data first" >&2 && exit 2; }

keys=$({
	echo COMPOSE_PROJECT_NAME
	grep -ohE '\$\{[A-Z0-9_]+' "$here/compose.app.yml" "$here/compose.app-vm.yml" | cut -c3-
} | sort -u | grep -vxE 'DATA_HOST_IP|APP_BIND_IP|APP_PEER_IP|FCM_CREDENTIALS_FILE')
umask 077
# noclobber: refuse OUT if it appeared since the check above, or is a link.
set -C
{
	echo "# The app part's settings, from the data VM's infra/.env (infra/app-env.sh, #176)."
	for k in $keys; do
		# The last line setting it, as compose reads .env.
		grep -E "^[[:space:]]*(export[[:space:]]+)?$k[[:space:]]*[=:]" "$here/.env" | tail -n 1 || true
	done
} >"$out"
echo "wrote $out: set DATA_HOST_IP, APP_BIND_IP and APP_PEER_IP in it for the app VM, and copy it the CAs (infra/README.md)" >&2
