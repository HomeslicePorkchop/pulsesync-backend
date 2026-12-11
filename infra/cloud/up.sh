#!/bin/sh
# Creates the GCP deployment (#180): `make cloud-up`. From a clean checkout
# of a commit pushed to origin, whose images `make cloud-push` pushed:
#
#   1. a budget alert on the project's billing account;
#   2. a VPC of its own with a subnet, Cloud NAT for outbound traffic, and
#      firewall rules that let in only what's listed below;
#   3. a global static IP for the load balancer, kept by cloud-down;
#   4. the VMs: a data VM, two app VMs and a sim VM, with private addresses
#      only, running as GCP_VM_SERVICE_ACCOUNT, with Docker (vm-setup.sh);
#   5. the data part on the data VM, then the app part on each app VM, from
#      the commit, with the pushed images (infra/README.md, "Running the
#      parts on separate hosts"); passwords and CAs are generated on the data
#      VM, and only the app part's settings and the CAs reach the app VMs,
#      through this machine, over IAP SSH;
#   6. a global external HTTPS load balancer in front of both app VMs' Kong,
#      with a Google-managed certificate for <ip>.sslip.io and HTTP
#      redirected to HTTPS.
#
# Safe to re-run: what exists is kept (firewall rules are set again, so a
# rule changed by hand is put back, as are the NAT's port settings; a
# stopped VM is started), and the stack
# is brought up to the current commit, one app VM at a time, each out of the
# load balancer while it's replaced. CLOUD_DRY_RUN=1 prints what it would
# create, and the firewall rules and NAT settings it would set again.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=infra/cloud/common.sh
. "$here/common.sh"
# shellcheck source=infra/cloud/layout.sh
. "$here/layout.sh"
cd "$(git rev-parse --show-toplevel)"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
trap 'rm -rf "$tmp"; exit 130' INT TERM HUP

step() { printf '\n== %s\n' "$*"; }
dry() { [ "${CLOUD_DRY_RUN:-}" = 1 ]; }

# --- Preflight -------------------------------------------------------------

[ -z "$(git status --porcelain)" ] ||
	die "the worktree has uncommitted changes; cloud-up deploys a pushed commit, so commit and push them first (git status)"
commit=$(git rev-parse --verify HEAD)
git fetch --quiet --prune origin || die "git fetch failed"
[ -n "$(git branch -r --contains "$commit" --list 'origin/*')" ] ||
	die "commit $commit isn't on any branch of origin; push it first"
for s in $SERVICES; do
	exists artifacts docker images describe "$IMAGE_REPO/$s:$commit" ||
		die "$IMAGE_REPO/$s:$commit isn't in the registry; run make cloud-push first"
done
account=$(gcloud config get-value account 2>/dev/null)
[ -n "$account" ] || die "gcloud isn't logged in: run gcloud auth login"

# The VMs' service account, on all four VMs with the cloud-platform scope, so
# every container on them can use its roles (infra/README.md, "Alert
# delivery"). Refuse it with any project role but FCM's: Editor, say, would
# let any container manage the project. Only the project's own policy is
# checked, not roles inherited from a folder or organization. (Pulling images is granted on the
# repository, not the project; see registry.sh.)
exists iam service-accounts describe "$GCP_VM_SERVICE_ACCOUNT" ||
	die "service account $GCP_VM_SERVICE_ACCOUNT not found in $GCP_PROJECT; create it first (infra/README.md, \"Alert delivery\")"
roles=$(gc projects get-iam-policy "$GCP_PROJECT" --flatten 'bindings[].members' \
	--filter "bindings.members=serviceAccount:$GCP_VM_SERVICE_ACCOUNT" --format 'value(bindings.role)') ||
	die "couldn't read $GCP_PROJECT's IAM policy, to check $GCP_VM_SERVICE_ACCOUNT's roles"
extra=$(echo "$roles" | grep -vx 'roles/firebasecloudmessaging.admin' | grep . || true)
[ -z "$extra" ] ||
	die "$GCP_VM_SERVICE_ACCOUNT has project roles beyond Firebase Cloud Messaging API Admin, which every container on the VMs could use: $(echo "$extra" | tr '\n' ' '); remove them first"

if ! dry; then
	cat <<EOF
This creates (or updates) the PulseSync deployment in project $GCP_PROJECT,
zone $GCP_ZONE, as $account, at commit $commit:
  data VM $CLOUD_DATA_MACHINE, 2 app VMs $CLOUD_APP_MACHINE, sim VM $CLOUD_SIM_MACHINE,
  Cloud NAT and a global HTTPS load balancer. It costs money while it runs
  (see infra/README.md, "GCP deployment"); make cloud-down removes it.
EOF
	printf 'Type the project ID to go ahead: '
	read -r answer || die "not confirmed (no input); nothing was created"
	[ "$answer" = "$GCP_PROJECT" ] || die "not confirmed; nothing was created"
fi

step "Enabling the Compute Engine, IAP, Cloud Billing and Billing Budget APIs (no-op if on)"
change services enable compute.googleapis.com iap.googleapis.com cloudbilling.googleapis.com billingbudgets.googleapis.com

# --- 1. Budget -------------------------------------------------------------

step "Budget alert"
if [ "$CLOUD_BUDGET_USD" = 0 ]; then
	echo "CLOUD_BUDGET_USD=0: skipped"
else
	# --billing-project: the Billing Budget API is billed to, and must be on
	# in, a project, which otherwise is gcloud's current one, not this.
	acct=$(gcloud billing projects describe "$GCP_PROJECT" --billing-project "$GCP_PROJECT" \
		--format 'value(billingAccountName)' 2>"$tmp/err" || true)
	acct=${acct#billingAccounts/}
	if [ -z "$acct" ]; then
		echo "WARNING: can't read $GCP_PROJECT's billing account, so no budget alert is set:" >&2
		cat "$tmp/err" >&2
	elif ! budgets=$(gcloud billing budgets list --billing-account "$acct" --billing-project "$GCP_PROJECT" \
		--filter "displayName=\"$BUDGET_NAME\"" --format 'value(name)' 2>"$tmp/err"); then
		echo "WARNING: can't list the budgets on billing account $acct, so no budget alert is set:" >&2
		cat "$tmp/err" >&2
	elif [ -n "$budgets" ]; then
		echo "Budget \"$BUDGET_NAME\" exists"
	elif dry; then
		echo "(dry run) would create budget \"$BUDGET_NAME\": $CLOUD_BUDGET_USD USD/month on $acct"
	elif gcloud billing budgets create --billing-account "$acct" --billing-project "$GCP_PROJECT" --display-name "$BUDGET_NAME" \
		--budget-amount "${CLOUD_BUDGET_USD}USD" --filter-projects "projects/$GCP_PROJECT" \
		--credit-types-treatment exclude-all-credits \
		--threshold-rule percent=0.5 --threshold-rule percent=0.9 --threshold-rule percent=1.0 >/dev/null 2>"$tmp/err"; then
		echo "Created budget \"$BUDGET_NAME\": $CLOUD_BUDGET_USD USD/month before credits, alerts at 50/90/100 %"
	else
		echo "WARNING: couldn't create the budget, so no budget alert is set:" >&2
		cat "$tmp/err" >&2
	fi
fi

# --- 2. Network ------------------------------------------------------------

step "Network $NET, subnet $SUBNET, Cloud NAT"
exists compute networks describe "$NET" ||
	change compute networks create "$NET" --subnet-mode custom
exists compute networks subnets describe "$SUBNET" --region "$GCP_REGION" ||
	change compute networks subnets create "$SUBNET" --network "$NET" --region "$GCP_REGION" \
		--range "$SUBNET_RANGE" --enable-private-ip-google-access
exists compute routers describe "$ROUTER" --region "$GCP_REGION" ||
	change compute routers create "$ROUTER" --network "$NET" --region "$GCP_REGION"
# Set again on a re-run, so a NAT created before these settings gets them.
if exists compute routers nats describe "$NAT" --router "$ROUTER" --region "$GCP_REGION"; then
	change compute routers nats update "$NAT" --router "$ROUTER" --region "$GCP_REGION" \
		--enable-dynamic-port-allocation --min-ports-per-vm "$NAT_MIN_PORTS" --max-ports-per-vm "$NAT_MAX_PORTS"
else
	change compute routers nats create "$NAT" --router "$ROUTER" --region "$GCP_REGION" \
		--nat-all-subnet-ip-ranges --auto-allocate-nat-external-ips \
		--enable-dynamic-port-allocation --min-ports-per-vm "$NAT_MIN_PORTS" --max-ports-per-vm "$NAT_MAX_PORTS"
fi

step "Firewall rules (the network denies all other inbound traffic)"
# rule NAME TARGET_TAG SOURCE_FLAG SOURCES PORTS DESCRIPTION: created, or set
# again if it exists, so a rule widened by hand is put back. `update` keeps
# any field it isn't given, so the other kinds of source and target are
# cleared explicitly, and the priority and enabled state set.
rule() {
	if exists compute firewall-rules describe "$1"; then
		case $3 in
		--source-tags) other=--source-ranges ;;
		*) other=--source-tags ;;
		esac
		change compute firewall-rules update "$1" --target-tags "$2" "$3" "$4" "$other=" \
			--source-service-accounts= --target-service-accounts= \
			--allow "$5" --priority 1000 --no-disabled --description "$6"
	else
		change compute firewall-rules create "$1" --network "$NET" --direction INGRESS \
			--target-tags "$2" "$3" "$4" --allow "$5" --description "$6"
	fi
}
rule "$FW_SSH" pulsesync --source-ranges "$IAP_RANGE" tcp:22 "SSH through IAP only"
rule "$FW_DATA_FROM_APP" pulsesync-data --source-tags pulsesync-app "$DATA_PORTS" \
	"The data stores, from the app VMs only (#176)"
rule "$FW_KAFKA_FROM_SIM" pulsesync-data --source-tags pulsesync-sim "$KAFKA_PORTS" \
	"Kafka's EXTERNAL listener, from the sim VM (bench)"
rule "$FW_LB" pulsesync-app --source-ranges "$LB_RANGES" "tcp:$KONG_PORT,tcp:$KONG_STATUS_PORT" \
	"Kong, from Google's load balancer and its health checks only"
rule "$FW_METRICS_FROM_DATA" pulsesync-app --source-tags pulsesync-data "$METRICS_PORTS" \
	"The services' and Kong's metrics, from the data VM's Prometheus only (#178)"
rule "$FW_PROMETHEUS_FROM_SIM" pulsesync-data --source-tags pulsesync-sim "$PROMETHEUS_PORT" \
	"Prometheus's API, from the sim VM only (#178)"
rule "$FW_APP_TO_APP" pulsesync-app --source-tags pulsesync-app "$APP_SERVICE_PORTS" \
	"Ingest's and the API's proxy ports, from the other app VM's Kong only (#198)"
# Any other rule on the network was added by hand: up.sh doesn't remove it,
# but it may let in more than the rules above.
others=$(gc compute firewall-rules list --filter "network~/networks/$NET\$" --format 'value(name)' 2>/dev/null || true)
for r in $others; do
	case " $FIREWALL_RULES " in *" $r "*) ;; *) echo "WARNING: firewall rule $r on $NET isn't one of cloud-up's; check what it lets in" >&2 ;; esac
done

# --- 3. Static IP ----------------------------------------------------------

step "Static IP $IP_NAME"
exists compute addresses describe "$IP_NAME" --global ||
	change compute addresses create "$IP_NAME" --global --ip-version IPV4
lb_ip=$(gc compute addresses describe "$IP_NAME" --global --format 'value(address)' 2>/dev/null || true)
if [ -z "$lb_ip" ]; then
	dry || die "couldn't read $IP_NAME's address"
	lb_ip=203.0.113.1 # documentation address, for the rest of the dry run
fi
domain=$lb_ip.sslip.io
echo "$lb_ip ($domain)"

# --- 4. VMs ----------------------------------------------------------------

# vm NAME ROLE MACHINE IP DISK_GB
vm() {
	if exists compute instances describe "$1" --zone "$GCP_ZONE"; then
		set -- "$@" "$(gc compute instances describe "$1" --zone "$GCP_ZONE" --format 'value(status,machineType.basename())')"
		echo "VM $1 exists ($6)"
		case $6 in
		*"	$3") ;;
		*) echo "WARNING: $1 isn't a $3; cloud-up doesn't change an existing VM's machine type (make cloud-down first, or change it in the console)" >&2 ;;
		esac
		case $6 in
		TERMINATED* | STOPPED*) change compute instances start "$1" --zone "$GCP_ZONE" ;;
		SUSPENDED*) change compute instances resume "$1" --zone "$GCP_ZONE" ;;
		STOPPING* | SUSPENDING* | REPAIRING*) die "$1 is ${6%%	*}; wait until it has stopped or is running, then run make cloud-up again" ;;
		esac
		return
	fi
	change compute instances create "$1" --zone "$GCP_ZONE" --machine-type "$3" \
		--subnet "$SUBNET" --private-network-ip "$4" --no-address \
		--service-account "$GCP_VM_SERVICE_ACCOUNT" --scopes cloud-platform \
		--tags "pulsesync,pulsesync-$2" \
		--image-family debian-12 --image-project debian-cloud \
		--boot-disk-size "${5}GB" --boot-disk-type pd-balanced \
		--shielded-secure-boot --shielded-vtpm --shielded-integrity-monitoring \
		--metadata "enable-oslogin=TRUE,block-project-ssh-keys=TRUE,pulsesync-registry=$REGISTRY_HOST" \
		--metadata-from-file "startup-script=$here/vm-setup.sh"
}
step "VMs"
vm "$DATA_VM" data "$CLOUD_DATA_MACHINE" "$DATA_IP" 100
# shellcheck disable=SC2086 # split into one address per app VM
set -- $APP_IPS
for v in $APP_VMS; do
	vm "$v" app "$CLOUD_APP_MACHINE" "$1" 30
	shift
done
vm "$SIM_VM" sim "$CLOUD_SIM_MACHINE" "$SIM_IP" 30

if dry; then
	echo
	echo "(dry run) would then wait for Docker on each VM, deploy the data part to $DATA_VM and the app part to $APP_VMS at $commit, and create the load balancer for $domain"
	exit 0
fi

step "Waiting for Docker on each VM (vm-setup.sh, a few minutes on first boot)"
# A VM whose first boot failed (a download, say) exists, so it isn't
# created again: after 5 minutes, its startup script is run once more.
for v in $DATA_VM $APP_VMS $SIM_VM; do
	start=$(date +%s)
	rerun=
	until ssh_vm "$v" "test -f /var/lib/pulsesync/setup-done" >/dev/null 2>"$tmp/err"; do
		waited=$(($(date +%s) - start))
		# Only once the first run has ended (two at once would race); the
		# one retry counts only if it ran, so a slow first boot that then
		# fails still gets it.
		# shellcheck disable=SC2016 # expanded on the VM
		if [ -z "$rerun" ] && [ "$waited" -ge 300 ] &&
			[ "$(ssh_vm "$v" '[ "$(systemctl show -p ActiveState --value google-startup-scripts.service)" = activating ] && echo running || echo ended' 2>/dev/null)" = ended ]; then
			echo "$v: running its startup script again"
			ssh_vm "$v" "sudo google_metadata_script_runner startup" || true
			rerun=1
		fi
		if [ "$waited" -ge 900 ]; then
			cat "$tmp/err" >&2
			die "$v isn't set up after 15 minutes: see the error above and its serial output (gcloud compute instances get-serial-port-output $v --zone $GCP_ZONE --project $GCP_PROJECT)"
		fi
		sleep 10
	done
	echo "$v ready"
done

# --- 5. The stack ----------------------------------------------------------

git archive --format=tar.gz -o "$tmp/src.tgz" "$commit"
# install_src VM: the commit's files, and only those, in REMOTE_DIR, keeping
# what's only on the VM (infra/.env and the TLS directories, which git
# doesn't track). Extracted beside it, then synced in with --delete, so a
# file the commit deleted (a migration, say) doesn't linger in a directory
# mounted whole. Synced, not swapped: the directories stay the same ones, so
# a running container's directory mounts (Kafka's kafka-tls, TimescaleDB's
# timescaledb/) still see them. --checksum, as git archive gives every file
# its commit's time, so two commits in the same second would look alike.
install_src() {
	scp_to "$1" "$tmp/src.tgz" pulsesync-src.tgz
	ssh_vm "$1" "set -e; d=$REMOTE_DIR; sudo rm -rf \$d.new; sudo mkdir -m 755 \$d.new
sudo tar -xzf pulsesync-src.tgz -C \$d.new; rm -f pulsesync-src.tgz; sudo mkdir -m 755 -p \$d
sudo rsync -a --checksum --delete --exclude /infra/.env --exclude /infra/kafka-tls/ --exclude /infra/redis-tls/ --exclude /infra/pg-tls/ \$d.new/ \$d/
sudo rm -rf \$d.new"
}
# wait_healthy VM: until the load balancer's health check passes on VM's
# Kong, so the next app VM isn't taken out before this one serves.
wait_healthy() {
	i=0
	until gc compute backend-services get-health "$BACKEND" --global --flatten 'status.healthStatus[]' \
		--format 'value(status.healthStatus.instance.basename(),status.healthStatus.healthState)' 2>/dev/null |
		grep -qx "$1	HEALTHY"; do
		i=$((i + 1))
		[ "$i" -le 60 ] || die "$1 isn't HEALTHY in the load balancer after 5 minutes; check its Kong (infra/README.md, \"GCP deployment\")"
		sleep 5
	done
}

step "Data part on $DATA_VM"
install_src "$DATA_VM"
ssh_vm "$DATA_VM" "sudo sh $REMOTE_DIR/infra/cloud/remote.sh data $DATA_IP $IMAGE_REPO $commit $lb_ip $APP_IPS $CLOUD_DASHBOARD_HOSTS"

step "App part on $APP_VMS"
# The app VMs' settings and the CAs pass through here, readable only by you,
# and are deleted once copied.
mkdir -m 700 "$tmp/app"
for f in app.env kafka-ca.pem redis-ca.pem pg-ca.pem; do
	scp_from "$DATA_VM" "pulsesync-app/$f" "$tmp/app/$f"
done
chmod 600 "$tmp/app"/*
ssh_vm "$DATA_VM" "rm -rf pulsesync-app"
# shellcheck disable=SC2086 # split into one address per app VM
set -- $APP_IPS
for v in $APP_VMS; do
	# On a re-run, out of the load balancer while its services are
	# replaced: its Kong would stay ready, and get requests, meanwhile.
	in_group=
	if exists compute instance-groups unmanaged describe "$GROUP" --zone "$GCP_ZONE" &&
		gc compute instance-groups unmanaged list-instances "$GROUP" --zone "$GCP_ZONE" --format 'value(instance.basename())' | grep -qx "$v"; then
		in_group=1
		gc compute instance-groups unmanaged remove-instances "$GROUP" --zone "$GCP_ZONE" --instances "$v"
		echo "$v: out of the load balancer; waiting 30 s for its connections to drain"
		sleep 30
	fi
	install_src "$v"
	ssh_vm "$v" "rm -rf pulsesync-app && mkdir -m 700 pulsesync-app"
	for f in app.env kafka-ca.pem redis-ca.pem pg-ca.pem; do
		scp_to "$v" "$tmp/app/$f" "pulsesync-app/$f"
	done
	# The other app VM's address, whose ingest and API this one's Kong falls
	# back to (#198).
	peer=
	for ip in $APP_IPS; do [ "$ip" = "$1" ] || peer=$ip; done
	ssh_vm "$v" "sudo sh $REMOTE_DIR/infra/cloud/remote.sh app $DATA_IP $1 $peer"
	if [ -n "$in_group" ]; then
		gc compute instance-groups unmanaged add-instances "$GROUP" --zone "$GCP_ZONE" --instances "$v"
		echo "$v: back in the load balancer; waiting for its health check"
		wait_healthy "$v"
	fi
	shift
done
rm -rf "$tmp/app"

# --- 6. Load balancer ------------------------------------------------------

step "Load balancer for https://$domain"
exists compute instance-groups unmanaged describe "$GROUP" --zone "$GCP_ZONE" ||
	gc compute instance-groups unmanaged create "$GROUP" --zone "$GCP_ZONE"
gc compute instance-groups unmanaged set-named-ports "$GROUP" --zone "$GCP_ZONE" --named-ports "http:$KONG_PORT"
members=$(gc compute instance-groups unmanaged list-instances "$GROUP" --zone "$GCP_ZONE" --format 'value(instance.basename())' 2>/dev/null || true)
for v in $APP_VMS; do
	echo "$members" | grep -qx "$v" ||
		gc compute instance-groups unmanaged add-instances "$GROUP" --zone "$GCP_ZONE" --instances "$v"
done
# Kong's readiness on its status port (#138's lb asks the same).
exists compute health-checks describe "$HEALTH_CHECK" --global ||
	gc compute health-checks create http "$HEALTH_CHECK" --global --port "$KONG_STATUS_PORT" \
		--request-path /status/ready --check-interval 5s --timeout 5s \
		--healthy-threshold 2 --unhealthy-threshold 2
# 3600 s, so the live feed's WebSockets stay open (Google closes a
# WebSocket after the backend service's timeout).
if ! exists compute backend-services describe "$BACKEND" --global; then
	gc compute backend-services create "$BACKEND" --global --load-balancing-scheme EXTERNAL_MANAGED \
		--protocol HTTP --port-name http --health-checks "$HEALTH_CHECK" --global-health-checks \
		--timeout 3600s
fi
gc compute backend-services describe "$BACKEND" --global --format 'value(backends[].group)' | grep -Eq "/instanceGroups/$GROUP(;|\$)" ||
	gc compute backend-services add-backend "$BACKEND" --global \
		--instance-group "$GROUP" --instance-group-zone "$GCP_ZONE" --balancing-mode UTILIZATION
exists compute url-maps describe "$URL_MAP" --global ||
	gc compute url-maps create "$URL_MAP" --global --default-service "$BACKEND"
exists compute ssl-certificates describe "$CERT" --global ||
	gc compute ssl-certificates create "$CERT" --global --domains "$domain"
exists compute target-https-proxies describe "$HTTPS_PROXY" --global ||
	gc compute target-https-proxies create "$HTTPS_PROXY" --global --url-map "$URL_MAP" --ssl-certificates "$CERT"
exists compute forwarding-rules describe "$HTTPS_RULE" --global ||
	gc compute forwarding-rules create "$HTTPS_RULE" --global --load-balancing-scheme EXTERNAL_MANAGED \
		--address "$IP_NAME" --target-https-proxy "$HTTPS_PROXY" --ports 443
# HTTP on the same address only redirects to HTTPS.
if ! exists compute url-maps describe "$REDIRECT_MAP" --global; then
	printf '%s\n' "name: $REDIRECT_MAP" "defaultUrlRedirect:" "  httpsRedirect: true" \
		"  redirectResponseCode: MOVED_PERMANENTLY_DEFAULT" >"$tmp/redirect.yaml"
	gc compute url-maps import "$REDIRECT_MAP" --global --source "$tmp/redirect.yaml"
fi
exists compute target-http-proxies describe "$HTTP_PROXY" --global ||
	gc compute target-http-proxies create "$HTTP_PROXY" --global --url-map "$REDIRECT_MAP"
exists compute forwarding-rules describe "$HTTP_RULE" --global ||
	gc compute forwarding-rules create "$HTTP_RULE" --global --load-balancing-scheme EXTERNAL_MANAGED \
		--address "$IP_NAME" --target-http-proxy "$HTTP_PROXY" --ports 80

step "Done"
cert=$(gc compute ssl-certificates describe "$CERT" --global --format 'value(managed.status)')
cat <<EOF
URL: https://$domain (static IP $lb_ip, kept by make cloud-down). Give
clients https://, never http://: port 80 only redirects, after the request,
API key and all, has crossed the internet unencrypted.
Certificate: $cert (a new one takes up to an hour to become ACTIVE; until
then, HTTPS fails)
Backends (each app VM's Kong; HEALTHY once its health check passes):
EOF
gc compute backend-services get-health "$BACKEND" --global --flatten 'status.healthStatus[]' \
	--format 'value(status.healthStatus.instance.basename(),status.healthStatus.healthState)' || true
