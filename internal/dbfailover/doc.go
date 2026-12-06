// Package dbfailover holds the check that the stack from `make up` survives
// losing its TimescaleDB primary, killed or frozen (#140): Patroni promotes
// the standby, every service reaches it without a restart, no telemetry
// ingest accepted is lost, threshold changes still reach the workers, and
// the old primary rejoins as the standby. It reports how long writes were
// unavailable. It stops and starts the database nodes, which would disturb
// tests running alongside it, so it isn't one of the integration tests:
// `make test-db-failover` runs it on its own, after them in CI.
package dbfailover
