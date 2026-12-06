# Settings shared by the GCP scripts in this directory (#156). Sourced, not run.
# Each can be set in the environment (the Makefile passes its own variables of
# the same names). Every gcloud command names GCP_PROJECT explicitly, so the
# developer's gcloud default project never matters.

GCP_PROJECT=${GCP_PROJECT:-pulsesync-48c25}
GCP_REGION=${GCP_REGION:-us-east1}
GCP_REPOSITORY=${GCP_REPOSITORY:-pulsesync}
GCP_VM_SERVICE_ACCOUNT=${GCP_VM_SERVICE_ACCOUNT:-pulsesync-alerts@$GCP_PROJECT.iam.gserviceaccount.com}

# Keep in sync with SERVICES in the Makefile.
SERVICES="ingest persist workers alerts api"

die() {
	echo "$*" >&2
	exit 1
}

# The values end up in gcloud arguments and image names, so only the
# characters GCP allows in them are accepted.
echo "$GCP_PROJECT" | grep -Eqx '[a-z][a-z0-9-]{4,28}[a-z0-9]' ||
	die "GCP_PROJECT \"$GCP_PROJECT\" isn't a valid project ID"
echo "$GCP_REGION" | grep -Eqx '[a-z]+-[a-z]+[0-9]+' ||
	die "GCP_REGION \"$GCP_REGION\" isn't a region name like us-east1"
echo "$GCP_REPOSITORY" | grep -Eqx '[a-z]([a-z0-9-]{0,61}[a-z0-9])?' ||
	die "GCP_REPOSITORY \"$GCP_REPOSITORY\" isn't a valid repository name"
echo "$GCP_VM_SERVICE_ACCOUNT" | grep -Eqx '[a-z][a-z0-9-]{4,28}[a-z0-9]@[a-z][a-z0-9-]{4,28}[a-z0-9]\.iam\.gserviceaccount\.com' ||
	die "GCP_VM_SERVICE_ACCOUNT \"$GCP_VM_SERVICE_ACCOUNT\" isn't a service account you created (NAME@PROJECT.iam.gserviceaccount.com)"

command -v gcloud >/dev/null || die "gcloud isn't installed: see https://cloud.google.com/sdk/docs/install"

REGISTRY_HOST=$GCP_REGION-docker.pkg.dev
# Images are $IMAGE_REPO/<service>:<commit>.
IMAGE_REPO=$REGISTRY_HOST/$GCP_PROJECT/$GCP_REPOSITORY
