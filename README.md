# pulsesync-backend
PulseSync backend: ingestion, stream workers, alert service, read/config API, Protobuf schemas and docker-compose infra (Go)

## Layout

| Path | Contents |
| --- | --- |
| `cmd/ingest` | Ingestion service: validates telemetry and produces it to Kafka |
| `cmd/workers` | Stream workers: Kafka consumer group, sliding windows, alert rules |
| `cmd/alerts` | Alert service: deduplication and FCM delivery |
| `cmd/api` | Read/config REST API and live WebSocket feed |
| `internal/` | Packages shared by the services (config, logging, service entrypoint) |
| `schemas/` | Protobuf definitions (see `schemas/README.md`) |
| `gen/` | Code generated from `schemas/` for Go, TypeScript, Dart and Python; don't edit by hand |
| `api/` | OpenAPI spec for the read/config API |
| `scripts/` | Developer scripts (`firebase-token.sh` gets an ID token for trying the API) |
| `infra/` | docker-compose for local infrastructure |

Each service has a multi-stage `Dockerfile` in its `cmd/<service>/` directory.

## Development

Requires Go 1.27.4+ (go.mod's version; older toolchains download it), [golangci-lint](https://golangci-lint.run) v2, [buf](https://buf.build) and Docker.

```sh
make build   # build every service into bin/
make test    # go test -race ./... (GOTESTFLAGS= make test to skip -race)
make lint    # golangci-lint
make vulncheck  # govulncheck: fails on known vulnerabilities the code can reach
make proto   # format, lint and regenerate Protobuf code into gen/
make up      # start local infrastructure and the services built so far (see infra/README.md)
make down    # stop it
make test-integration  # tests against the running stack from make up
make test-failover     # kill each Kafka node in turn and check nothing stops (#137); not alongside other tests
make test-db-failover  # kill the TimescaleDB primary under load and check nothing is lost (#140); not alongside other tests
make db-roles          # which TimescaleDB node is the primary
make docker  # build a container image per service
```

Services read `LOG_LEVEL` (`debug`, `info`, `warn`, `error`; default `info`) and log JSON to stdout. Logs redact secrets, vitals and personal details and hash patient/device IDs, but they're still sensitive: read the rules in [docs/logging.md](docs/logging.md) before logging anything about patients. Set `LOG_HASH_KEY` (32+ characters, the same for every service) so ID hashes match across services; persist, the API's live feed and the alert service also use it to check that alerts were signed by the workers (see [Stored telemetry and alerts](infra/README.md#stored-telemetry-and-alerts)).

Services connect to Kafka over TLS, logging in with SASL/SCRAM-SHA-512 as their own Kafka user, and may only use their own topics and consumer group: `KAFKA_SASL_USERNAME` and `KAFKA_SASL_PASSWORD` (or `KAFKA_SASL_PASSWORD_FILE`, a file holding it, e.g. a Docker secret), and `KAFKA_TLS_CA_FILE` (the CA that signed the brokers' certificates), all required. See [Kafka security](infra/README.md#kafka-security).

### Ingest

Devices reach ingest through Kong (`http://localhost:8000/v1/telemetry`) with their fleet's API key in the `apikey` header; a missing or wrong key gets `401`, and a fleet over its rate limit gets `429` (see [infra/README.md](infra/README.md#kong)). `POST /v1/telemetry` accepts one `pulsesync.v1.TelemetryFrame`, as `application/x-protobuf` (or `application/protobuf`) or as `application/json` for debugging. The body may be at most 4 KiB in either format. Replies:

| Status | Body | Meaning |
| --- | --- | --- |
| `202` | | Kafka acknowledged the frame on the `telemetry` topic, keyed by `device_id`. |
| `400` | a fixed reason, e.g. `invalid_spo2` | Invalid frame: undecodable, IDs over 64 characters or not `[A-Za-z0-9._-]` starting with a letter or digit, vitals outside plausible ranges, or `sent_at` more than 5 minutes from the server clock. |
| `403` | `forbidden` | The device isn't registered with a patient in the `devices` table, or `patient_id` isn't its assigned patient, or the request didn't come through Kong (no valid `X-PulseSync-Gateway-Key`, #80). The reason is in the metrics only. |
| `405`, `413`, `415` | a fixed reason | Not a POST, body over 4 KiB, or another content type. |
| `503` | `unavailable` | Kafka didn't acknowledge within 4 s, or too many frames are waiting for it (`Retry-After: 1`); or the device registry is older than `INGEST_REGISTRY_MAX_AGE` because the database is unreachable (`Retry-After` is `INGEST_REGISTRY_REFRESH`, 30 s). Retry with the same frame: storage (#8) deduplicates on `(device_id, seq, sent_at)`, so a frame that arrives twice is stored once. |

Ingest overwrites `ingested_at`, and measures `sent_at` to `ingested_at` in `ingest_transit_delay_seconds` (see [Alert latency](infra/README.md#alert-latency)). Settings: `DATABASE_URL` (required), `INGEST_GATEWAY_KEY` (required: at least 32 letters and digits, the key Kong sends in `X-PulseSync-Gateway-Key`), `KAFKA_BROKERS` (default `kafka-1:9092,kafka-2:9092,kafka-3:9092`), `INGEST_ADDR` (`:8081`), `INGEST_METRICS_ADDR` (`:9101`, serves `/metrics` and `/healthz`), `INGEST_MAX_SKEW` (`5m`), `INGEST_REGISTRY_REFRESH` (`30s`), `INGEST_REGISTRY_MAX_AGE` (`5m`, longer than `INGEST_REGISTRY_REFRESH`: while reloads fail, how old the registry may get before ingest rejects every frame with `503`), `INGEST_DRAIN` (`15s`, `0s` to `1m`: once told to stop, how long ingest keeps serving while its `/healthz` on `INGEST_ADDR` answers `503`, so Kong takes it out of the rotation first; see [Scaling ingest and the API](infra/README.md#scaling-ingest-and-the-api); set `0s` when running ingest by hand without Kong, or stopping it waits that long).

### Persist

`persist` stores every frame from the `telemetry` topic in the TimescaleDB `telemetry` hypertable, in batches, in its own Kafka consumer group so storage never slows alerting. Offsets are committed only after a batch is stored and redelivered frames are skipped, so a restart neither loses nor duplicates a frame. Telemetry is compressed after a day and kept for 30 days. It stores every alert from the `alerts` topic the same way, in the `alerts` hypertable, for the API's alert history (#39). Settings: `DATABASE_URL` (required), `KAFKA_BROKERS` (default `kafka-1:9092,kafka-2:9092,kafka-3:9092`), `PERSIST_GROUP` (`persist`), `PERSIST_ALERTS_GROUP` (`persist-alerts`, the alerts topic's group), `PERSIST_BATCH_SIZE` (`1000`), `PERSIST_MAX_SKEW` (`5m`, at most `1h`; must match `INGEST_MAX_SKEW`, and compose sets both from `TELEMETRY_MAX_SKEW` in `infra/.env`), `PERSIST_METRICS_ADDR` (`:9102`, serves `/metrics` and `/healthz`), `PERSIST_UNHEALTHY_AFTER` (`2m`, 10s to 1h: how long either consumer's inserts may keep failing before `/healthz` fails). See [infra/README.md](infra/README.md#stored-telemetry-and-alerts).

### Stream workers

The stream workers (`workers`) consume the `telemetry` topic in the `workers` consumer group and keep each patient's sliding window of each vital in Redis, so any worker can take over any partition and scaling or restarting them loses no state. Windows are ordered by ingest's clock (`ingested_at`), not the device's. Offsets are committed only after a batch is in Redis, and redelivered frames change nothing. `internal/workers.Windows` reads a window. Settings: `REDIS_PASSWORD` (required), `REDIS_USERNAME` (empty for Redis's default user; compose uses `pulsesync`), `REDIS_TLS_CA_FILE` (required: Redis is reached over TLS, verified against this CA only; see [Redis security](infra/README.md#redis-security)), `REDIS_ADDR` (`redis:6379`), `REDIS_SENTINEL_ADDRS` (comma-separated; when set, the primary is found through these Sentinels and followed across a failover instead of `REDIS_ADDR`, and before each batch is committed the workers wait briefly for the replica to confirm it, committing without it while the replica is down; see [Redis failover](infra/README.md#redis-failover)), `REDIS_SENTINEL_MASTER` (`pulsesync`), `KAFKA_BROKERS` (`kafka-1:9092,kafka-2:9092,kafka-3:9092`), `WORKERS_GROUP` (`workers`), `WORKERS_BATCH_SIZE` (`1000`), `WORKERS_WINDOW` (`60s`, 1s to 10m), `WORKERS_MAX_SKEW` (`5m`, at most `1h`; compose sets it from `TELEMETRY_MAX_SKEW`), `WORKERS_METRICS_ADDR` (`:9103`). After writing a batch, the workers evaluate every frame against the patient's thresholds (the `thresholds` table, with defaults seeded by migration `000003`) and publish an `Alert` to the `alerts` topic for each new condition (a redelivered trigger may repeat it with the same `alert_id`); repeat breaches of an ongoing condition are suppressed, a lasting one alerts again every `WORKERS_ALERT_RENOTIFY`, and frames older than `WORKERS_ALERT_MAX_AGE` raise no alerts. Further settings: `DATABASE_URL` (required, for the thresholds), `WORKERS_THRESHOLDS_REFRESH` (`30s`), `WORKERS_THRESHOLDS_CACHE_MAX_AGE` (`24h`, 1m to 720h: the oldest cached thresholds a worker may start from while the database is down), `WORKERS_ALERT_MAX_AGE` (`30s`), `WORKERS_ALERT_CLEAR_AFTER` (`60s`), `WORKERS_ALERT_RENOTIFY` (`5m`). The workers also flag devices that stop sending, publishing a `DeviceStatus` to the `device-status` topic and a disconnect alert: `WORKERS_HEARTBEAT_TIMEOUT` (`5s`), `WORKERS_HEARTBEAT_INTERVAL` (`1s`), `WORKERS_HEARTBEAT_MAX_LAG` (`30s`, 10s to 1h; see [Heartbeat detection](infra/README.md#heartbeat-detection)). See [infra/README.md](infra/README.md#sliding-windows), [Alert rules](infra/README.md#alert-rules) and [Heartbeat detection](infra/README.md#heartbeat-detection).

### API

`api` serves the REST API and live WebSocket feed for the dashboard and mobile app, reached through Kong at `http://localhost:8000`, documented in [api/openapi.yaml](api/openapi.yaml): wards, patients and devices; each patient's effective thresholds, with ward defaults and patient overrides that clinicians can set or reset (audited, and applied by the stream workers within about a second); telemetry history as time-bucketed aggregates; each user's FCM tokens and the patients and wards they follow, from which `internal/recipients` gives the alert service a patient's push recipients; and live telemetry, alerts and device status by patient or ward. Every request needs a Firebase ID token from a user on the `staff` list (`make seed-staff`). Settings: `DATABASE_URL` (required), `FIREBASE_PROJECT_ID` (required; compose uses `pulsesync-48c25`), `KAFKA_BROKERS` (`kafka-1:9092,kafka-2:9092,kafka-3:9092`), `API_ADDR` (`:8082`), `API_METRICS_ADDR` (`:9104`), `API_MAX_SKEW` (`5m`; compose sets it from `TELEMETRY_MAX_SKEW`), `API_LIVE_ORIGINS` (`localhost:5173,127.0.0.1:5173`). See [infra/README.md](infra/README.md#api).
