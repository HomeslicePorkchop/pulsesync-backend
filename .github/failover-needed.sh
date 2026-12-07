#!/bin/sh
# Reads the paths a pull request changes, one per line, and prints
# failover=true unless every one is known not to affect the failover tests
# (make test-failover, make test-db-failover), then failover=false (#193).
#
# A list of what can't matter rather than of what can: a file nobody thought
# of, or a new one, runs the tests instead of skipping them. No paths (an
# empty diff) runs them too.
#
# Kept out of this list on purpose: infra/prometheus/ apart from its rules
# (test-db-failover reads Prometheus), infra/.env.example and init-env.sh
# (they make the stack's .env), .dockerignore (the images), api/ and
# schemas/ (the services and their tests).
set -eu

n=0
while IFS= read -r path; do
	[ -n "$path" ] || continue
	n=$((n + 1))
	case "$path" in
	*.md | docs/* | LICENSE | .gitignore | .gitattributes | .golangci.yml) ;;
	.github/dependabot.yml) ;;
	scripts/*) ;;
	# The GCP deployment's own files; local stacks don't use them.
	infra/cloud/* | infra/compose.app-vm.yml | infra/compose.data-vm.yml) ;;
	infra/app-env.sh | infra/check-app-vm.sh | infra/check-parts.py) ;;
	# Dashboards and alert routing: checked by make monitoring-check, and
	# nothing in the failover tests reads them.
	infra/grafana/* | infra/alertmanager/* | infra/prometheus/rules/*) ;;
	*)
		echo "failover=true"
		echo "runs the failover tests: $path" >&2
		exit 0
		;;
	esac
done

if [ "$n" -eq 0 ]; then
	echo "failover=true"
	echo "no changed paths read; running the failover tests" >&2
	exit 0
fi
echo "failover=false"
echo "none of the $n changed paths affects the failover tests" >&2
