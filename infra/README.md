# infra

Local infrastructure for the PulseSync services, defined in `docker-compose.yml`.

```sh
make up     # start everything and wait until all health checks pass
make down   # stop and remove the containers (data volumes are kept)
```

`make up` is safe to re-run. On the first run it creates `infra/.env` from `.env.example` with random passwords (the file is gitignored and readable only by you). After the services are healthy it runs two one-shot jobs: `kafka-init` creates the Kafka topics, and `migrate` applies the SQL migrations in `../migrations`.

## Services

All ports are bound to `127.0.0.1`. Change them in `infra/.env` if they clash with something else.

| Service | Image | Host port | Notes |
| --- | --- | --- | --- |
| Kafka (KRaft, no ZooKeeper) | `apache/kafka` | 9094 | Containers use `kafka:9092`; host processes use `localhost:9094`. Auto topic creation is off. |
| Redis | `redis` | 6379 | Password `REDIS_PASSWORD`; append-only persistence. |
| TimescaleDB (PostgreSQL 18) | `timescale/timescaledb` | 5432 | User/password/database from `infra/.env`. |
| Kong (DB-less) | `kong` | 8000 proxy | Declarative config in `kong/kong.yml`; routes arrive with #5. The admin API isn't published (it has no auth and accepts cross-origin requests); inspect it from inside the container (see below). |
| Prometheus | `prom/prometheus` | 9090 | Scrape config in `prometheus/prometheus.yml`; 7-day retention. |
| Grafana | `grafana/grafana` | 3000 | Log in as `admin` / `GRAFANA_ADMIN_PASSWORD`. The "PulseSync stack overview" dashboard is provisioned from `grafana/dashboards/`. |
| Kafka UI (Redpanda Console) | `redpandadata/console` | 8080 | Browse topics and messages. No authentication: only use it with synthetic data (#17). |

Images are pinned by tag and digest in `docker-compose.yml`.

The Kong image has no `curl`, so query its admin API with OpenResty, e.g. to list the loaded routes:

```sh
docker compose -f infra/docker-compose.yml exec kong resty -e \
  'print(require("resty.http").new():request_uri("http://127.0.0.1:8001/routes").body)'
```

## Kafka topics

| Topic | Partitions | Message |
| --- | --- | --- |
| `telemetry` | 12 (`TELEMETRY_PARTITIONS`) | `pulsesync.v1.TelemetryFrame` |
| `alerts` | 3 (`ALERTS_PARTITIONS`) | `pulsesync.v1.Alert` |
| `device-status` | 3 (`DEVICE_STATUS_PARTITIONS`) | `pulsesync.v1.DeviceStatus` |

A consumer group can use at most one consumer per partition, so `telemetry` supports up to 12 stream workers (it splits evenly across 1, 2, 3, 4, 6 or 12). `kafka-init` never shrinks or changes an existing topic: to change a partition count, wipe the data (below) or use `kafka-topics.sh --alter`.

## Database migrations

Migrations live in `../migrations` as numbered [golang-migrate](https://github.com/golang-migrate/migrate) files (`NNNNNN_name.up.sql` / `.down.sql`). Add a new pair for every schema change, never edit an applied one. `make up` applies anything new.

## Wiping all data

```sh
docker compose -p pulsesync down --volumes
```

This deletes the Kafka, Redis, TimescaleDB, Prometheus and Grafana volumes. `infra/.env` is kept, so the credentials stay the same.

**If you delete `infra/.env`, wipe the volumes too.** The volumes remember the passwords and Kafka cluster ID they were created with, so after `make up` generates new ones, Kafka exits with `Invalid cluster.id` and `migrate` fails with `password authentication failed`.
