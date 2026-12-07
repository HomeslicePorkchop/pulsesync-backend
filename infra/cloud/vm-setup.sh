#!/bin/sh
# The VMs' startup script (#180), run as root by Google's guest agent on every
# boot of the Debian 12 image up.sh creates them from. It holds no secrets:
# instance metadata, where it's kept, is readable by anything on the VM.
#
# Installs rootful Docker with the compose plugin from Docker's own apt
# repository, with Docker's iptables rules and without its userland proxy
# (infra/README.md, "Running the parts on separate hosts": the data VM's
# TimescaleDB lets its superuser log in only from its own containers, which
# relies on published ports keeping a remote client's address), make and
# rsync (up.sh's install_src).
# Lets root's docker pull from Artifact Registry with the VM's service
# account. Safe to re-run: each step checks what's there.
set -eu
registry=$(curl -fsS -H 'Metadata-Flavor: Google' \
	http://metadata.google.internal/computeMetadata/v1/instance/attributes/pulsesync-registry)
done_file=/var/lib/pulsesync/setup-done

export DEBIAN_FRONTEND=noninteractive
if ! command -v docker >/dev/null || ! docker compose version >/dev/null 2>&1 || ! command -v make >/dev/null || ! command -v rsync >/dev/null; then
	# Waits for apt's lock, which apt-daily may hold on first boot.
	apt="apt-get -o DPkg::Lock::Timeout=600"
	$apt update -q
	$apt install -yq ca-certificates curl gnupg make openssl rsync
	install -m 0755 -d /etc/apt/keyrings
	curl -fsSL https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc
	chmod a+r /etc/apt/keyrings/docker.asc
	# shellcheck source=/dev/null # the VM's own
	. /etc/os-release
	echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/debian $VERSION_CODENAME stable" \
		>/etc/apt/sources.list.d/docker.list
	$apt update -q
	$apt install -yq docker-ce docker-ce-cli containerd.io docker-compose-plugin
fi

# Before the stack starts. "iptables" is left at its default (true): without
# Docker's NAT rules, published ports would go through the proxy too.
mkdir -p /etc/docker
want='{"userland-proxy": false}'
if [ "$(cat /etc/docker/daemon.json 2>/dev/null)" != "$want" ]; then
	printf '%s\n' "$want" >/etc/docker/daemon.json
	systemctl restart docker
fi
systemctl enable --now docker

# Root's docker logs in to the regional registry with the VM's service
# account (gcloud is part of Google's Debian image).
gcloud auth configure-docker "$registry" --quiet >/dev/null

mkdir -p "$(dirname "$done_file")"
touch "$done_file"
