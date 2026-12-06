#!/bin/sh
# Builds the five service images for linux/amd64 and pushes them to the
# Artifact Registry repository made by registry.sh, tagged with the current
# git commit (#156). Run it with `make cloud-push`, which runs
#   push.sh check            refuse a dirty worktree, a commit on no branch of
#                            origin, or a Go that isn't the Dockerfiles'; prints
#                            the commit;
#   make vulncheck           with that Go;
#   push.sh push <commit>    build and push, if HEAD is still <commit>.
#
# The images are built from `git archive` of the commit, not the worktree, so
# nothing uncommitted or ignored (infra/.env, keys) can end up in them. They're
# built in a builder created for this run and removed after it, so no other
# build on this machine shares its cache mounts (the Go module and build
# caches): a Dockerfile built while reviewing a branch can't plant code in a
# release. All five are built before any is pushed, so a failed build pushes
# nothing, and each is pushed by that builder, never from the local image
# store. An image whose tag is already in the repository is skipped: tags are
# immutable, so nobody can move it once pushed.
set -eu
. "$(dirname "$0")/common.sh"
cd "$(git rev-parse --show-toplevel)"

# The builder's image: a BuildKit release, pinned by digest (Dependabot doesn't
# see this line; update it by hand).
BUILDKIT_IMAGE=moby/buildkit:v0.35.1@sha256:baf6138eb8c37644800c7c913fba051e840ebb9ba13eaf92d92ef9a1712d0b4c

check_clean() {
	# Untracked files count too: they may be meant for the commit.
	[ -z "$(git status --porcelain)" ] ||
		die "the worktree has uncommitted changes, so the images wouldn't match a commit; commit or stash them first (git status)"
}

case "${1:-}" in
check)
	check_clean
	commit=$(git rev-parse --verify HEAD)
	# So the image's source can be looked at by anyone who can see the repo.
	# --prune, so a branch deleted on GitHub doesn't count.
	git fetch --quiet --prune origin || die "git fetch failed"
	[ -n "$(git branch -r --contains "$commit" --list 'origin/*')" ] ||
		die "commit $commit isn't on any branch of origin; push it first"
	# govulncheck checks the standard library of the Go that runs it, so that
	# must be the Go the Dockerfiles build with.
	want=$(sed -n 's/^FROM golang:\([0-9][0-9.]*\)-.*/go\1/p' cmd/*/Dockerfile | sort -u)
	[ "$(echo "$want" | wc -l)" -eq 1 ] && [ -n "$want" ] ||
		die "the Dockerfiles don't all build with one Go version: $(echo $want)"
	have=$(go env GOVERSION) || die "go isn't installed"
	[ "$have" = "$want" ] ||
		die "Go here is $have but the images are built with $want, so vulncheck would check the wrong standard library; install $want (or run with GOTOOLCHAIN=$want)"
	echo "$commit"
	exit 0
	;;
push)
	commit=${2:-}
	echo "$commit" | grep -Eqx '[0-9a-f]{40}' || die "usage: $0 push <commit> (run make cloud-push)"
	;;
*) die "usage: $0 check | push <commit> (run make cloud-push)" ;;
esac

# Again: a change or a new commit made while vulncheck ran would otherwise go
# unnoticed.
check_clean
[ "$(git rev-parse --verify HEAD)" = "$commit" ] ||
	die "HEAD moved from $commit while vulncheck ran; run make cloud-push again"
command -v docker-credential-gcloud >/dev/null ||
	die "docker-credential-gcloud isn't on PATH; it comes with gcloud (in the same directory as gcloud)"
gcloud auth print-access-token --project "$GCP_PROJECT" >/dev/null ||
	die "gcloud isn't logged in; run gcloud auth login"

echo "Pushing $commit to $IMAGE_REPO (project $GCP_PROJECT)" >&2

# The Docker engine the current context points at, before DOCKER_CONFIG
# changes below would make the CLI forget the context. Only a local engine:
# a remote one would need the context's TLS files too.
docker_host=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
case "$docker_host" in
unix://* | npipe://*) ;;
*) die "Docker engine $docker_host isn't local; run make cloud-push with a local Docker engine" ;;
esac

tmp=$(mktemp -d)
builder=pulsesync-release-$$
cleanup() {
	docker buildx rm --force "$builder" >/dev/null 2>&1 || true
	rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 130' INT TERM HUP

# A Docker config of this run's own: it only names gcloud's credential helper
# for the registry, so ~/.docker/config.json is neither needed nor changed,
# and no token is written to disk: the helper asks gcloud for a short-lived
# one at each push, as the active gcloud account. The builder is recorded here
# too, so it never appears in your `docker buildx ls`.
mkdir "$tmp/docker"
printf '{"credHelpers": {"%s": "gcloud"}}\n' "$REGISTRY_HOST" >"$tmp/docker/config.json"
export DOCKER_CONFIG="$tmp/docker" DOCKER_HOST="$docker_host"
unset DOCKER_CONTEXT

# 0: pushed; 1: not in the repository. Anything else (no access, API off, no
# network) stops the run, rather than rebuilding and pushing again.
pushed() {
	if out=$(gcloud artifacts docker images describe "$1" --project "$GCP_PROJECT" 2>&1); then
		return 0
	fi
	# gcloud 594 says "Image not found." for a tag that isn't in the
	# repository, and NOT_FOUND for a repository that doesn't exist.
	case "$out" in
	*"images.describe) Image not found."*) return 1 ;;
	*NOT_FOUND*) die "repository $IMAGE_REPO not found; run make cloud-registry first" ;;
	*) die "couldn't check whether $1 is pushed: $out" ;;
	esac
}

git archive --format tar -o "$tmp/context.tar" "$commit"

todo=
for s in $SERVICES; do
	ref=$IMAGE_REPO/$s:$commit
	if pushed "$ref"; then
		echo "$ref is already pushed; skipping" >&2
	else
		todo="$todo $s"
	fi
done
if [ -z "$todo" ]; then
	echo "All five images for $commit are already pushed." >&2
	exit 0
fi

docker buildx create --name "$builder" --driver docker-container \
	--driver-opt "image=$BUILDKIT_IMAGE" --bootstrap "$docker_host" >/dev/null

# build <service> <options...>
build() {
	b=$1
	shift
	docker buildx build --builder "$builder" --platform linux/amd64 \
		-f "cmd/$b/Dockerfile" \
		--label "org.opencontainers.image.revision=$commit" \
		-t "$IMAGE_REPO/$b:$commit" "$@" - <"$tmp/context.tar"
}

# Build all of them first, keeping the result only in the builder's cache...
for s in $todo; do
	echo "Building $IMAGE_REPO/$s:$commit" >&2
	build "$s" --output type=cacheonly
done
# ...then push each from the builder: every step is cached by now.
for s in $todo; do
	build "$s" --push --metadata-file "$tmp/$s.json"
	echo "Pushed $IMAGE_REPO/$s:$commit ($(sed -n 's/.*"containerimage.digest": *"\([^"]*\)".*/\1/p' "$tmp/$s.json"))" >&2
done

echo >&2
echo "Images for $commit are in $IMAGE_REPO. To run them, set in infra/.env:" >&2
echo "  PULSESYNC_IMAGE_REPO=$IMAGE_REPO" >&2
echo "  PULSESYNC_IMAGE_TAG=$commit" >&2
echo "  PULSESYNC_PULL_POLICY=always" >&2
