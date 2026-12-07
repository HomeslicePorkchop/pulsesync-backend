// Package dbroles holds the integration tests of the services' TimescaleDB
// users and of TLS (#167): each user logs in only over TLS, isn't a
// superuser, can run what its service needs, and is refused the rest. The
// users and their grants are set by infra/timescaledb/db-init.sh.
package dbroles
