#!/bin/sh
# Deletes the GCP deployment up.sh created (#180): `make cloud-down`. Removes
# the load balancer and its certificate, the VMs with their disks (the
# deployment's data, passwords and CAs go with the data VM's), the firewall
# rules, Cloud NAT and the network. Keeps the static IP, so the dashboard's
# VITE_API_BASE_URL (https://<ip>.sslip.io) stays valid for the next
# cloud-up, and the image registry and the budget alert. Safe to re-run:
# what's already gone is skipped. CLOUD_DRY_RUN=1 prints what it would delete.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=infra/cloud/common.sh
. "$here/common.sh"
# shellcheck source=infra/cloud/layout.sh
. "$here/layout.sh"

account=$(gcloud config get-value account 2>/dev/null)
[ -n "$account" ] || die "gcloud isn't logged in: run gcloud auth login"
if [ "${CLOUD_DRY_RUN:-}" != 1 ]; then
	cat <<EOF
This deletes the PulseSync deployment in project $GCP_PROJECT, zone $GCP_ZONE,
as $account: the load balancer, the VMs and their disks (everything stored
on the data VM), the firewall rules, Cloud NAT and the network. The static
IP, the registry and the budget are kept.
EOF
	printf 'Type the project ID to go ahead: '
	read -r answer || die "not confirmed (no input); nothing was deleted"
	[ "$answer" = "$GCP_PROJECT" ] || die "not confirmed; nothing was deleted"
fi

# gone DESCRIBE_ARGS -- DELETE_ARGS: deletes it if it exists.
gone() {
	desc=
	for a in "$@"; do
		shift
		[ "$a" = -- ] && break
		desc="$desc $a"
	done
	# shellcheck disable=SC2086 # the arguments are fixed names, without spaces
	if exists $desc; then
		change "$@"
	fi
}

echo "== Load balancer"
gone compute forwarding-rules describe "$HTTP_RULE" --global -- compute forwarding-rules delete "$HTTP_RULE" --global
gone compute forwarding-rules describe "$HTTPS_RULE" --global -- compute forwarding-rules delete "$HTTPS_RULE" --global
gone compute target-http-proxies describe "$HTTP_PROXY" --global -- compute target-http-proxies delete "$HTTP_PROXY" --global
gone compute target-https-proxies describe "$HTTPS_PROXY" --global -- compute target-https-proxies delete "$HTTPS_PROXY" --global
gone compute url-maps describe "$REDIRECT_MAP" --global -- compute url-maps delete "$REDIRECT_MAP" --global
gone compute url-maps describe "$URL_MAP" --global -- compute url-maps delete "$URL_MAP" --global
gone compute ssl-certificates describe "$CERT" --global -- compute ssl-certificates delete "$CERT" --global
gone compute backend-services describe "$BACKEND" --global -- compute backend-services delete "$BACKEND" --global
gone compute health-checks describe "$HEALTH_CHECK" --global -- compute health-checks delete "$HEALTH_CHECK" --global
gone compute instance-groups unmanaged describe "$GROUP" --zone "$GCP_ZONE" -- \
	compute instance-groups unmanaged delete "$GROUP" --zone "$GCP_ZONE"

echo "== VMs"
vms=
for v in $DATA_VM $APP_VMS $SIM_VM; do
	! exists compute instances describe "$v" --zone "$GCP_ZONE" || vms="$vms $v"
done
# shellcheck disable=SC2086 # names without spaces
[ -z "$vms" ] || change compute instances delete $vms --zone "$GCP_ZONE" --delete-disks all

echo "== Firewall rules, Cloud NAT, network"
for r in $FIREWALL_RULES; do
	gone compute firewall-rules describe "$r" -- compute firewall-rules delete "$r"
done
gone compute routers describe "$ROUTER" --region "$GCP_REGION" -- compute routers delete "$ROUTER" --region "$GCP_REGION"
gone compute networks subnets describe "$SUBNET" --region "$GCP_REGION" -- \
	compute networks subnets delete "$SUBNET" --region "$GCP_REGION"
gone compute networks describe "$NET" -- compute networks delete "$NET"

ip=$(gc compute addresses describe "$IP_NAME" --global --format 'value(address)' 2>/dev/null || true)
echo
echo "Done. Kept: static IP $IP_NAME${ip:+ ($ip)}, the registry $IMAGE_REPO and the budget alert."
