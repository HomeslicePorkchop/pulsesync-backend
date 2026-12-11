# The GCP deployment's layout (#180), shared by up.sh and down.sh. Sourced
# after common.sh, not run. Each setting can be set in the environment (the
# Makefile passes its own variables of the same names).
#
# One data VM, two app VMs and a sim VM in GCP_ZONE, on a VPC of their own
# (not the project's default network, whose default-allow-internal rule would
# let every VM reach every port), with no external addresses: Cloud NAT gives
# them outbound access, IAP gives you SSH, and Google's load balancer is the
# only way in from the internet.

GCP_ZONE=${GCP_ZONE:-$GCP_REGION-b}
CLOUD_DATA_MACHINE=${CLOUD_DATA_MACHINE:-e2-standard-8}
CLOUD_APP_MACHINE=${CLOUD_APP_MACHINE:-e2-standard-8}
CLOUD_SIM_MACHINE=${CLOUD_SIM_MACHINE:-e2-standard-8}
# A monthly budget on the project's billing account, in US dollars, with
# alerts at 50 %, 90 % and 100 % of it; 0 skips it. It counts spending
# before credits, so it warns as credits are used up, not only once they're
# gone.
CLOUD_BUDGET_USD=${CLOUD_BUDGET_USD:-300}
# The hosted dashboard's hosts (pulsesync-dashboard#45, Firebase Hosting in
# the same project), the only browser origins the API accepts (#179).
CLOUD_DASHBOARD_HOSTS=${CLOUD_DASHBOARD_HOSTS:-$GCP_PROJECT.web.app,$GCP_PROJECT.firebaseapp.com}

echo "$GCP_ZONE" | grep -Eqx "$GCP_REGION-[a-z]" ||
	die "GCP_ZONE \"$GCP_ZONE\" isn't a zone of $GCP_REGION, like $GCP_REGION-b"
for m in "$CLOUD_DATA_MACHINE" "$CLOUD_APP_MACHINE" "$CLOUD_SIM_MACHINE"; do
	echo "$m" | grep -Eqx '[a-z][a-z0-9]*-[a-z0-9-]+' || die "\"$m\" isn't a machine type like e2-standard-4"
done
echo "$CLOUD_BUDGET_USD" | grep -Eqx '[0-9]+' || die "CLOUD_BUDGET_USD \"$CLOUD_BUDGET_USD\" isn't a whole number of dollars"
# case first, as it looks at the whole value: grep would accept one with a
# newline if any line matched, and it's passed on an SSH command line.
case $CLOUD_DASHBOARD_HOSTS in *[!a-z0-9.,-]* | "") die "CLOUD_DASHBOARD_HOSTS \"$CLOUD_DASHBOARD_HOSTS\" isn't a comma-separated list of host names" ;; esac
echo "$CLOUD_DASHBOARD_HOSTS" | grep -Eqx '[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+(,[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)+)*' ||
	die "CLOUD_DASHBOARD_HOSTS \"$CLOUD_DASHBOARD_HOSTS\" isn't a comma-separated list of host names"

# Names of everything up.sh creates, so down.sh deletes exactly that.
NET=pulsesync
SUBNET=pulsesync-$GCP_REGION
SUBNET_RANGE=10.10.0.0/24
ROUTER=pulsesync-router
NAT=pulsesync-nat
# Cloud NAT's ports per VM: by default 64, so a VM can hold only about 64
# connections to one address at a time, such as the sim VM's simulated
# devices to the load balancer (pulsesync-sim-bench#9: 5,000 devices timed
# out). Dynamic allocation gives a VM more as it needs them, up to the max.
NAT_MIN_PORTS=64
NAT_MAX_PORTS=16384
DATA_VM=pulsesync-data
APP_VMS="pulsesync-app-1 pulsesync-app-2"
SIM_VM=pulsesync-sim
# The VMs' private addresses, fixed so the data VM's address can go in the
# app VMs' settings before they exist, and stays the same across cloud-up
# and cloud-down.
DATA_IP=10.10.0.10
APP_IPS="10.10.0.21 10.10.0.22"
SIM_IP=10.10.0.30
IP_NAME=pulsesync-lb-ip
GROUP=pulsesync-app
HEALTH_CHECK=pulsesync-kong
BACKEND=pulsesync-kong
URL_MAP=pulsesync-https
REDIRECT_MAP=pulsesync-http-redirect
CERT=pulsesync-cert
HTTPS_PROXY=pulsesync-https
HTTP_PROXY=pulsesync-http
HTTPS_RULE=pulsesync-https
HTTP_RULE=pulsesync-http
BUDGET_NAME="PulseSync ($GCP_PROJECT)"
# Firewall rules, all on NET.
FW_SSH=pulsesync-allow-iap-ssh
FW_DATA_FROM_APP=pulsesync-allow-app-to-data
FW_KAFKA_FROM_SIM=pulsesync-allow-sim-to-kafka
FW_LB=pulsesync-allow-lb-to-kong
FW_METRICS_FROM_DATA=pulsesync-allow-data-to-metrics
FW_PROMETHEUS_FROM_SIM=pulsesync-allow-sim-to-prometheus
FW_APP_TO_APP=pulsesync-allow-app-to-app
FIREWALL_RULES="$FW_SSH $FW_DATA_FROM_APP $FW_KAFKA_FROM_SIM $FW_LB $FW_METRICS_FROM_DATA $FW_PROMETHEUS_FROM_SIM $FW_APP_TO_APP"

# Google's ranges: IAP's TCP forwarding, and the global external Application
# Load Balancer's proxies and health checks (infra/README.md, "Behind a load
# balancer").
IAP_RANGE=35.235.240.0/20
LB_RANGES=35.191.0.0/16,130.211.0.0/22
# What the data VM publishes (infra/compose.data-vm.yml) and the app VMs'
# Kong: its proxy port and its status port, which the health check asks.
DATA_PORTS=tcp:9094,tcp:9096,tcp:9097,tcp:6379,tcp:6380,tcp:26379-26381,tcp:5432-5433
KAFKA_PORTS=tcp:9094,tcp:9096,tcp:9097
KONG_PORT=8000
KONG_STATUS_PORT=8100
# What the data VM's Prometheus scrapes on each app VM (#178;
# infra/prometheus/scrape/vms.yml): the services' metrics ports and Kong's
# status port. And Prometheus's own port, which the sim VM reads.
METRICS_PORTS=tcp:9101-9105,tcp:$KONG_STATUS_PORT
# Ingest's and the API's proxy ports, which each app VM's Kong also sends to
# on the other app VM when its own copy is down (#198).
APP_SERVICE_PORTS=tcp:8081,tcp:8082
PROMETHEUS_PORT=tcp:9090

# Where the stack lives on each VM, owned by root, which runs docker.
REMOTE_DIR=/opt/pulsesync

# gc runs gcloud in GCP_PROJECT. With CLOUD_DRY_RUN=1, a command that would
# change something is printed instead (read-only ones still run, so a dry
# run shows what would be created or deleted).
gc() {
	gcloud --project "$GCP_PROJECT" --quiet "$@"
}
change() {
	if [ "${CLOUD_DRY_RUN:-}" = 1 ]; then
		printf '(dry run) gcloud'
		printf ' %s' "$@"
		echo
	else
		gc "$@"
	fi
}
# exists KIND... checks whether a resource exists (e.g. exists compute
# networks describe pulsesync).
exists() {
	gc "$@" >/dev/null 2>&1
}
# ssh_vm VM COMMAND runs COMMAND on VM over IAP (the VMs have no external
# address). scp_to VM SRC DEST and scp_from VM SRC DEST copy files.
ssh_vm() {
	vm=$1
	shift
	gc compute ssh "$vm" --zone "$GCP_ZONE" --tunnel-through-iap --command "$*"
}
scp_to() {
	gc compute scp --zone "$GCP_ZONE" --tunnel-through-iap "$2" "$1:$3"
}
scp_from() {
	gc compute scp --zone "$GCP_ZONE" --tunnel-through-iap "$1:$2" "$3"
}
