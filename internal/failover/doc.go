// Package failover holds the checks that the stack from `make up` keeps
// working with any one of its parts stopped: any one of its three Kafka
// nodes, after which a restarted node must rejoin every partition's in-sync
// replicas on its own (#137), and any one copy of an app service or of Kong
// (#138). They stop and start containers, which would disturb tests running
// alongside them, so they aren't integration tests: `make test-failover`
// runs them on their own, after the integration tests in CI.
package failover
