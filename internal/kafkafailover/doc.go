// Package kafkafailover holds the check that the stack from `make up` keeps
// accepting telemetry and raising alerts with any one of its three Kafka
// nodes stopped, and that a restarted node rejoins every partition's in-sync
// replicas on its own (#137). It stops and starts the nodes, which would
// disturb tests running alongside it, so it isn't one of the integration
// tests: `make test-failover` runs it on its own, after them in CI.
package kafkafailover
