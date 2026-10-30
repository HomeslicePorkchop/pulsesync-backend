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
| `schemas/` | Protobuf definitions, generated into `gen/go/` with buf |
| `infra/` | docker-compose for local infrastructure |

Each service has a multi-stage `Dockerfile` in its `cmd/<service>/` directory.

## Development

Requires Go 1.27+, [golangci-lint](https://golangci-lint.run) v2, [buf](https://buf.build) and Docker.

```sh
make build   # build all four services into bin/
make test    # go test -race ./... (GOTESTFLAGS= make test to skip -race)
make lint    # golangci-lint
make proto   # lint and generate Protobuf code
make up      # start local infrastructure
make down    # stop it
make docker  # build a container image per service
```

Services read `LOG_LEVEL` (`debug`, `info`, `warn`, `error`; default `info`) and log JSON to stdout.
