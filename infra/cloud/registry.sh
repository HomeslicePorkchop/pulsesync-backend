#!/bin/sh
# Creates the Artifact Registry Docker repository that `make cloud-push`
# pushes the service images to, and lets the VMs' service account pull from
# it (#156). Safe to run again: it creates only what's missing, and the role
# binding is added only if it isn't there.
#
# Tags are immutable: once <service>:<commit> is pushed, it can't be moved to
# another image or deleted, so a tag always names the image built from that
# commit.
set -eu
. "$(dirname "$0")/common.sh"

echo "Enabling the Artifact Registry API in $GCP_PROJECT (no-op if it's on)"
gcloud services enable artifactregistry.googleapis.com --project "$GCP_PROJECT"

# The account must exist before it's granted a role; it isn't created here,
# as it's the one the VMs run as (see infra/README.md, "Alert delivery").
gcloud iam service-accounts describe "$GCP_VM_SERVICE_ACCOUNT" --project "$GCP_PROJECT" >/dev/null ||
	die "service account $GCP_VM_SERVICE_ACCOUNT not found in $GCP_PROJECT; create it first (see infra/README.md)"

if gcloud artifacts repositories describe "$GCP_REPOSITORY" \
	--project "$GCP_PROJECT" --location "$GCP_REGION" >/dev/null 2>&1; then
	echo "Repository $GCP_REPOSITORY already exists in $GCP_REGION"
	# A repository created by hand might allow tags to move.
	immutable=$(gcloud artifacts repositories describe "$GCP_REPOSITORY" \
		--project "$GCP_PROJECT" --location "$GCP_REGION" \
		--format 'value(dockerConfig.immutableTags)')
	[ "$immutable" = True ] ||
		die "repository $GCP_REPOSITORY allows tags to be moved; run: gcloud artifacts repositories update $GCP_REPOSITORY --project $GCP_PROJECT --location $GCP_REGION --immutable-tags"
else
	echo "Creating repository $GCP_REPOSITORY in $GCP_REGION"
	gcloud artifacts repositories create "$GCP_REPOSITORY" \
		--project "$GCP_PROJECT" --location "$GCP_REGION" \
		--repository-format docker --immutable-tags \
		--description "PulseSync service images, tagged with the git commit (make cloud-push)"
fi

# On this repository only, not the project, so the account can't read any
# other repository.
echo "Granting roles/artifactregistry.reader on $GCP_REPOSITORY to $GCP_VM_SERVICE_ACCOUNT"
gcloud artifacts repositories add-iam-policy-binding "$GCP_REPOSITORY" \
	--project "$GCP_PROJECT" --location "$GCP_REGION" \
	--member "serviceAccount:$GCP_VM_SERVICE_ACCOUNT" \
	--role roles/artifactregistry.reader >/dev/null

echo "Repository ready: $IMAGE_REPO"
