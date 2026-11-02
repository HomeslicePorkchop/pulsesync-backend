# pulsesync-backend
PulseSync backend: ingestion, stream workers, alert service, read/config API, Protobuf schemas and docker-compose infra (Go)

## Layout

| Path | Contents |
| --- | --- |
| `cmd/ingest` | Ingestion service: validates telemetry and produces it to Kafka |
| `cmd/workers` | Stream workers: Kafka consumer group, sliding windows, rules |
| `cmd/alerts` | Alert service: deduplication and FCM delivery |
| `cmd/api` | Read/config REST API and live WebSocket feed |
| `internal/` | Packages shared by the services (config, logging, service entrypoint) |
| `schemas/` | Protobuf definitions (see `schemas/README.md`) |
| `gen/` | Code generated from `schemas/` for Go, TypeScript, Dart and Python; don't edit by hand |
| `infra/` | docker-compose for local infrastructure |

Each service has a multi-stage `Dockerfile` in its `cmd/<service>/` directory.

## Development

Requires Go 1.27+, [golangci-lint](https://golangci-lint.run) v2, [buf](https://buf.build) and Docker.

```sh
make build   # build all four services into bin/
make test    # go test -race ./... (GOTESTFLAGS= make test to skip -race)
make lint    # golangci-lint
make proto   # format, lint and regenerate Protobuf code into gen/
make up      # start local infrastructure
make down    # stop it
make docker  # build a container image per service
```

Services read `LOG_LEVEL` (`debug`, `info`, `warn`, `error`; default `info`) and log JSON to stdout. Logs redact secrets, vitals and personal details and hash patient/device IDs, but they're still sensitive: read the rules in [docs/logging.md](docs/logging.md) before logging anything about patients. Set `LOG_HASH_KEY` (32+ characters, the same for every service) so ID hashes match across services.
