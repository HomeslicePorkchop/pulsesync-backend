#!/bin/sh
# Tests failover-needed.sh: sh .github/failover-needed-test.sh (#193).
set -eu
here=$(dirname "$0")
fail=0

check() {
	want=$1
	shift
	got=$(printf '%s\n' "$@" | sh "$here/failover-needed.sh" 2>/dev/null)
	if [ "$got" != "failover=$want" ]; then
		echo "FAIL: $* -> $got, want failover=$want"
		fail=1
	fi
}

# Skipped: docs, the GCP deployment, monitoring that the tests don't read.
check false README.md
check false docs/logging.md infra/README.md
check false infra/cloud/up.sh infra/cloud/layout.sh
check false infra/compose.app-vm.yml infra/check-parts.py
check false infra/prometheus/rules/alerts.yml infra/grafana/dashboards/x.json
check false .github/dependabot.yml scripts/firebase-token.sh

# Run: anything the stack or the tests use, or that nobody listed.
check true internal/workers/workers.go
check true README.md internal/failover/failover_test.go
check true cmd/ingest/Dockerfile
check true go.mod
check true infra/docker-compose.yml
check true infra/compose.data.yml
check true infra/kong/kong.yml
check true infra/timescaledb/patroni.yml
check true infra/redis/sentinel.sh
check true infra/prometheus/prometheus.yml
check true infra/.env.example
check true .github/workflows/ci.yml
check true .github/failover-needed.sh
check true .github/actions/stack-up/action.yml
check true Makefile
check true some/new/file.txt
# A path in a listed directory's name but not under it.
check true infra/cloudy.sh
# No paths at all.
check true ""

[ "$fail" -eq 0 ] && echo "ok"
exit "$fail"
