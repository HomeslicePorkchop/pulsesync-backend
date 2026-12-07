#!/bin/sh
# Lets a Firebase user use the cloud deployment's API (#179): `make
# cloud-staff STAFF_UID=<Firebase UID> STAFF_EMAIL=<email>
# STAFF_ROLE=clinician|viewer`. Runs `make seed-staff PART=data` on the
# data VM over IAP SSH, as up.sh deploys. The values are checked here, as
# they're passed on the SSH command line: a Firebase UID is letters and
# digits, and the email is plain. They're checked with `case`, which looks at
# the whole value (grep would accept one with a newline if any line matched),
# and single-quoted on the remote command line besides. STAFF_ROLE has no
# default: running this again for a user sets their role, so it's always
# said, rather than defaulting to clinician, who can edit thresholds.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=infra/cloud/common.sh
. "$here/common.sh"
# shellcheck source=infra/cloud/layout.sh
. "$here/layout.sh"

uid=${STAFF_UID:-} email=${STAFF_EMAIL:-} role=${STAFF_ROLE:-}
usage="usage: make cloud-staff STAFF_UID=<Firebase UID> STAFF_EMAIL=<email> STAFF_ROLE=clinician|viewer"
[ -n "$uid" ] && [ -n "$email" ] && [ -n "$role" ] || die "$usage"
case $uid in
*[!A-Za-z0-9]*) die "STAFF_UID \"$uid\" isn't a Firebase UID (letters and digits; Authentication → Users in the Firebase console)" ;;
esac
[ ${#uid} -le 128 ] || die "STAFF_UID is longer than a Firebase UID"
case $email in
*[!A-Za-z0-9._%+@-]* | -*) die "STAFF_EMAIL \"$email\" isn't a plain email address" ;;
esac
echo "$email" | grep -Eqx '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}' ||
	die "STAFF_EMAIL \"$email\" isn't a plain email address"
case $role in
clinician | viewer) ;;
*) die "STAFF_ROLE must be clinician or viewer, not \"$role\"" ;;
esac

exists compute instances describe "$DATA_VM" --zone "$GCP_ZONE" ||
	die "$DATA_VM doesn't exist in $GCP_PROJECT: run make cloud-up first"
cmd="cd $REMOTE_DIR && sudo make seed-staff PART=data STAFF_UID='$uid' STAFF_EMAIL='$email' STAFF_ROLE='$role'"
if [ "${CLOUD_DRY_RUN:-}" = 1 ]; then
	echo "(dry run) on $DATA_VM: $cmd"
	exit 0
fi
ssh_vm "$DATA_VM" "$cmd"
ip=$(gc compute addresses describe "$IP_NAME" --global --format 'value(address)' 2>/dev/null || true)
echo "$email ($uid) may now use the deployment${ip:+ at https://$ip.sslip.io} as $role"
