# infra

Local infrastructure for the PulseSync services, defined in `docker-compose.yml`.

```sh
make up     # start the infrastructure (not the opt-in Kafka UI), then build and start the services
make down   # stop and remove the containers (data volumes are kept)
```

`make up` is safe to re-run, though it ends by recreating Kong, so connections through Kong (telemetry, live feeds) drop for a few seconds on every run (#75). On the first run it creates `infra/.env` from `.env.example` with random passwords (the file is gitignored and readable only by you). After the services are healthy it runs two one-shot jobs: `kafka-init` creates the Kafka topics, and `migrate` applies the SQL migrations in `../migrations`. `kafka-init` also sets the services' Kafka users and permissions (see [Kafka security](#kafka-security)). It then registers the simulator's devices (`make seed-sim`, below) and builds and starts the PulseSync services (compose profile `app`).

## Services

All ports are bound to `127.0.0.1`. Change them in `infra/.env` if they clash with something else (`KAFKA_1_HOST_PORT`, `KAFKA_2_HOST_PORT`, `KAFKA_3_HOST_PORT`, `REDIS_HOST_PORT`, `POSTGRES_HOST_PORT`, `KONG_PROXY_HOST_PORT`, `PROMETHEUS_HOST_PORT`, `GRAFANA_HOST_PORT`, `KAFKA_UI_HOST_PORT`); `make test-integration` follows them.

### More than one checkout

Each checkout's stack runs as a compose project, `pulsesync` unless `COMPOSE_PROJECT_NAME` in `infra/.env` (or the environment) says otherwise (#133). The project owns the containers and the data volumes, and the services' images are tagged with it (`localhost/<project>/ingest:dev`, and so on; the `localhost/` prefix means they're never pulled from Docker Hub, even with `--pull always`). Checkouts with the same name share them, so `make up` in one replaces the other's containers and images and reuses its volumes, whose passwords and Kafka cluster ID come from the other checkout's `infra/.env`. Give each extra checkout or git worktree its own name, such as `pulsesync-review`, **before its first `make up`**, since that run creates `infra/.env` and starts the stack straight away:

```sh
sh infra/init-env.sh        # creates infra/.env, as make up would
# set COMPOSE_PROJECT_NAME=pulsesync-review in infra/.env, then:
make up
```

The name must be written out (not `${VAR}`) and use lowercase letters, digits, `-` and `_`, starting and ending with a letter or digit, since it's also the images' repository name. `make up`, `make down` and `make docker` follow it and refuse an invalid one. To rename a checkout, run `make down` first: afterwards `make down` only reaches the new name, so the old containers would keep running and holding the ports. The new name starts with new, empty volumes; the old project's are kept until you wipe them (below, with its old name). To run two stacks at once, also give one of them different `*_HOST_PORT`s.

| Service | Image | Host port | Notes |
| --- | --- | --- | --- |
| Kafka (KRaft, no ZooKeeper), 3 nodes `kafka-1` to `kafka-3` | `apache/kafka` | 9094, 9096, 9097 | Containers use `kafka-1:9092,kafka-2:9092,kafka-3:9092`; host processes use `localhost:9094,localhost:9096,localhost:9097`. Both need TLS and a Kafka user (see [Kafka security](#kafka-security)). Auto topic creation is off. Any one node can stop without losing data or stopping the services (see [Kafka nodes](#kafka-nodes)). |
| Redis | `redis` | 6379 | Password `REDIS_PASSWORD`; append-only persistence. |
| TimescaleDB (PostgreSQL 18) | `timescale/timescaledb` | 5432 | User/password/database from `infra/.env`. Telemetry reporting to Timescale is off (`timescaledb.telemetry_level=off`). |
| Kong (DB-less) | `kong` | 8000 proxy | Routes `POST /v1/telemetry` to ingest, with fleet API keys and rate limiting, and relays the dashboard's API and live feed to `api` (see [Kong](#kong) below). The admin API isn't published (it has no auth and accepts cross-origin requests); inspect it from inside the container (see below). |
| Prometheus | `prom/prometheus` | 9090 | Scrape config in `prometheus/prometheus.yml`, alert rules in `prometheus/rules/`; 7-day retention. |
| Alertmanager | `prom/alertmanager` | none | Sends Prometheus's alerts to a Discord channel and pings a dead man's switch (see [Monitoring alerts](#monitoring-alerts)). Not published: its API has no authentication. See its alerts and silences in Grafana. |
| Grafana | `grafana/grafana` | 3000 | Log in as `admin` / `GRAFANA_ADMIN_PASSWORD`. The "PulseSync stack overview" and "PulseSync alert latency" dashboards are provisioned from `grafana/dashboards/`. |
| Kafka UI (Redpanda Console) | `redpandadata/console` | 8080 | Browse topics and messages. Not started by `make up`; opt-in only (see [Kafka UI](#kafka-ui)). Its Kafka user `kafka-ui` can read the services' topics but not write. |
| Ingest | built from `cmd/ingest` | none | `POST /v1/telemetry` on 8081, served only for requests Kong forwards (see [Kong](#kong)). `/metrics` and `/healthz` on 9101 inside the compose network only, so ingest can be scaled (see [Scaling ingest and the API](#scaling-ingest-and-the-api)); Prometheus scrapes every instance as job `ingest`. |
| Persist | built from `cmd/persist` | none | Stores every frame from `telemetry` in TimescaleDB (consumer group `persist`), and every alert from `alerts` for the alert history (group `persist-alerts`). `/metrics` and `/healthz` on 9102 inside the compose network only, so persist can be scaled; Prometheus scrapes every instance as job `persist`. |
| API | built from `cmd/api` | none | The read/config REST API and live WebSocket feed (see [API](#api) below), on 8082, reachable only through Kong. `/metrics` and `/healthz` on 9104 inside the compose network only, so the API can be scaled; Prometheus scrapes every instance as job `api`. |
| Stream workers | built from `cmd/workers` | none | Keep each patient's sliding windows of vitals in Redis and publish threshold alerts to `alerts` (consumer group `workers`). `/metrics` and `/healthz` on 9103 inside the compose network only, so the workers can be scaled; Prometheus scrapes every instance as job `workers`. |
| Alert service | built from `cmd/alerts` | none | Push each alert on `alerts` to its followers' phones and browsers through FCM (consumer group `alerts`; see [Alert delivery](#alert-delivery)). `/metrics` and `/healthz` on 9105 inside the compose network only, so it can be scaled; Prometheus scrapes every instance as job `alerts`. |

Images are pinned by tag and digest in `docker-compose.yml`.

### Kafka UI

The Kafka UI has no authentication and accepts any `Host` header, so a web page could reach it through DNS rebinding and read the `telemetry` and `alerts` topics (patient IDs and vitals). Its write actions fail, since its Kafka user may only read (#79). It is in the compose profile `debug`, which `make up` and plain `docker compose up` leave off. Start it only when you need it, with synthetic data (#17), and stop it afterwards:

```sh
docker compose -f infra/docker-compose.yml --profile debug up -d --wait kafka-ui   # http://localhost:8080
docker compose -f infra/docker-compose.yml --profile debug rm -sf kafka-ui
```

Never start it in a shared environment. Compose also turns the profile on whenever `COMPOSE_PROFILES` includes `debug` or `*`, so don't set that in your shell or in `infra/.env`: every `make up` would then start the UI. A stack started before the UI became opt-in keeps its running container until `make down`.

The Kong image has no `curl`, so query its admin API with OpenResty, e.g. to list the loaded routes:

```sh
docker compose -f infra/docker-compose.yml exec kong resty -e \
  'print(require("resty.http").new():request_uri("http://127.0.0.1:8001/routes").body)'
```

## Kong

Kong's config is `kong/kong.yml`. It's a template: `kong/render.sh` fills in the `SIM_FLEET_*`, `INGEST_GATEWAY_KEY`, `DASHBOARD_ORIGINS` and `API_*_RATE_LIMIT` placeholders from `infra/.env` when the container starts, then starts Kong. Kong can't read key-auth credentials from environment references, and the keys must stay out of git.

- **Devices authenticate per fleet.** Each fleet is a Kong consumer with one API key, sent in the `apikey` header (Kong ignores a key in the URL, since its access log records URLs). A request with no key or a wrong one gets `401` and never reaches ingest. Kong strips the key before forwarding, and passes the fleet's name to ingest in `X-Consumer-Username`.
- **Only Kong can reach ingest (#80).** Every container on the compose network can connect to `ingest:8081`, so ingest doesn't rely on the network: Kong adds `INGEST_GATEWAY_KEY` (generated in `infra/.env` by `make up`) to every telemetry request it forwards, in `X-PulseSync-Gateway-Key`, after removing any copy the client sent. Ingest answers anything without it with `403 forbidden` and counts it as `ingest_frames_rejected_total{reason="not_from_gateway"}`, so a rising count means something is trying to skip Kong. `/healthz` stays open for Kong's health checks. To change the key, edit `infra/.env` and run `make up`. It recreates Kong first and ingest only at its end, so telemetry gets `403` until it finishes. It then recreates Kong once more, since a Kong started before the app containers were up or replaced can keep reporting stale or no upstream addresses (#75).
- **The simulator's fleet** is the consumer `sim`, with the key `SIM_FLEET_API_KEY` that `make up` generates in `infra/.env`. Give it to [pulsesync-sim-bench](https://github.com/HomeslicePorkchop/pulsesync-sim-bench) as `PULSESYNC_API_KEY`; its default URL, `http://localhost:8000/v1/telemetry`, is Kong. If your `infra/.env` predates the key, `make up` adds it.
- **Routes.** `POST /v1/telemetry` goes to ingest. The API's REST prefixes (`/v1/me`, `/v1/wards`, `/v1/patients`, `/v1/devices`, `/v1/thresholds`; GET, POST, PUT and DELETE) and the live feed (`GET /v1/live`) go to `api`, as the Kong services `api` and `api-live`. Any other method or path gets `404` (from Kong, or from the API for an unknown path under one of its prefixes), and a body over the route's limit gets `413` before it is forwarded: 8 KiB for telemetry and the live feed, 96 KiB for the REST API, whose largest bodies are follows lists (#9).
- **The API's routes have no key-auth.** Kong passes `Authorization` through and the API checks the Firebase ID token itself (see [API](#api)), so a request with no token, a bad one, or only a device's fleet key gets `401` from the API.
- **CORS.** Kong answers browser preflights for the REST routes itself, allowing only the origins in `DASHBOARD_ORIGINS` (default `http://localhost:5173,http://127.0.0.1:5173`, the dashboard's dev server); a preflight from any other origin gets no `Access-Control-Allow-Origin`. It allows `GET`, `POST`, `PUT` and `DELETE` with `Authorization` and `Content-Type`, without credentials (tokens never go in cookies). The live feed has no CORS: browsers don't preflight WebSockets, and the API checks `Origin` against `API_LIVE_ORIGINS`, so keep the two lists in step.
- **The API's routes are rate-limited per client IP,** separately from telemetry: `API_RATE_LIMIT` REST requests per minute (default 600) and `API_LIVE_RATE_LIMIT` live-feed upgrades per minute (default 30, which bounds connections that never authenticate). Over a limit, Kong replies `429` with `Retry-After` and a `{"message": …}` body. Everyone behind one address shares its budget: on a dev machine the dashboard and `make test-integration` count together, and so would every workstation behind a hospital's NAT. Kong counts the address that connects to it, unless it's behind a load balancer (see [Behind a load balancer](#behind-a-load-balancer)).
- **Load balancing.** Each service goes to an upstream that lists every instance, with health checks (see [Scaling ingest and the API](#scaling-ingest-and-the-api)).
- **Live-feed timeouts.** `api-live` allows 75 s between reads or writes; the API pings every 30 s, so an idle feed stays open (checked for 5+ minutes through Kong).
- **Each fleet is rate-limited** to `SIM_FLEET_RATE_LIMIT` requests per second (default 20,000, twice Experiment 2's peak), counted per Kong node. Over the limit, Kong replies `429` with `Retry-After`. Responses carry `X-RateLimit-Limit-Second` and `X-RateLimit-Remaining-Second`.
- **To add a fleet** (for example one per load generator), add a consumer with its own key placeholder in `kong.yml`, check and substitute it in `render.sh`, pass it in `docker-compose.yml` and add it to `.env.example` with the value `generate`.

### Behind a load balancer

Behind a load balancer, every request reaches Kong from the balancer's address, so all clients would share one `API_RATE_LIMIT` and `API_LIVE_RATE_LIMIT` budget, and Kong's access log would show only the balancer (#147). Three settings in `infra/.env` make Kong take the client's IP from a header instead, which its access log and the per-IP limits then use:

- `KONG_TRUSTED_IPS`: the addresses and CIDR ranges whose header Kong believes, comma-separated. A request from any other address is counted by that address, whatever its header says.
- `KONG_REAL_IP_HEADER`: the header, such as `X-Forwarded-For`.
- `KONG_REAL_IP_RECURSIVE`: must be `on`: Kong takes the rightmost address in the header that isn't in `KONG_TRUSTED_IPS`. Off, it would take the rightmost one, which behind Google's load balancer is the balancer's own.

Leave all three empty (the default) wherever clients connect to Kong directly, as on a dev machine: Kong then counts the connecting address, as before. Trusting an address a client can connect from would let it send any IP in the header and dodge the limits, so `render.sh` refuses ranges wider than `/8` (IPv4) or `/32` (IPv6), trusted addresses without the header or without recursive on, and the other two settings without trusted addresses.

**Google's global external Application Load Balancer** (#15) connects to backends from its GFE proxy ranges, `35.191.0.0/16` and `130.211.0.0/22` (Google's [firewall rules](https://cloud.google.com/load-balancing/docs/firewall-rules) page, checked December 2026), and appends `CLIENT_IP,LOAD_BALANCER_IP` to `X-Forwarded-For`, after whatever the client sent ([X-Forwarded-For header](https://cloud.google.com/load-balancing/docs/https#x-forwarded-for_header)). `LOAD_BALANCER_IP` is the forwarding rule's external IP, so trust it too and search recursively; Kong then skips it and takes the client's IP, ignoring anything the client put before it:

```sh
KONG_TRUSTED_IPS=35.191.0.0/16,130.211.0.0/22,<forwarding rule IP>
KONG_REAL_IP_HEADER=X-Forwarded-For
KONG_REAL_IP_RECURSIVE=on
```

Without the forwarding rule's IP, every client would be counted as the balancer again. If the balancer has an IPv6 forwarding rule as well, trust that address too, or every IPv6 client shares one budget. Even then, Kong limits each IPv6 address on its own, and one client often has a whole `/64` to rotate through, so prefer an IPv4-only frontend for now. This is only safe if the app VMs' firewall accepts connections to Kong from the GFE ranges alone (#15): a client reaching Kong directly from another address is counted by that address, but one inside a trusted range could pick its IP. After a deploy, check Kong's access log (`docker compose -f infra/docker-compose.yml logs kong`) shows your own public IP for a request through the load balancer, not a `35.191` or `130.211` address or the balancer's. A `172.x` or `127.0.0.1` address means the path into the container loses the source address (Docker's userland proxy, or a proxy on the VM): fix that path rather than trusting the address, which would trust whatever passes through it.

**The hosted dashboard's origins** (#15) are set in the same file: `DASHBOARD_ORIGINS=https://pulsesync-48c25.web.app` and `API_LIVE_ORIGINS=pulsesync-48c25.web.app`, adding `https://pulsesync-48c25.firebaseapp.com` and `pulsesync-48c25.firebaseapp.com` if the dashboard is opened there too.

### Latency Kong adds

Measured on the local stack (WSL 2, Docker Desktop), with a load client inside the compose network sending 200 frames/s from 100 devices for 20 s, once directly to ingest and once through Kong. These are round-trip times of accepted requests, two runs each. This is latency at light load (2% of Experiment 2's 10,000 frames/s), not under load:

| Path | p50 | p90 | p99 |
| --- | --- | --- | --- |
| Directly to ingest | 3.1–3.3 ms | 3.3–3.7 ms | 3.6–4.1 ms |
| Through Kong | 3.6–3.7 ms | 3.9 ms | 4.2–4.3 ms |

So Kong adds about 0.5 ms at the median (0.3–0.6 ms across runs) and under 1 ms at p99. Kong's own Prometheus metric agrees: at least 99% of `kong_kong_latency_ms` observations (time spent in Kong, excluding ingest) fall in its first bucket, 1 ms or less. The histogram can't resolve anything finer, so the query below returns a value under 1 ms whenever that holds. The first request after Kong starts takes seconds (warm-up), which showed up as one 3.6 s outlier in the first run. To see Kong's processing time during an experiment:

```promql
histogram_quantile(0.99, sum by (le) (rate(kong_kong_latency_ms_bucket{service="ingest"}[1m])))
```

Rechecked after Kong moved to upstreams with health checks and a 5 s DNS lifetime (#58), the same way, against the previous config on the same day. Runs alternated, two each after a warm-up run. Through Kong, p50 was 3.62–3.70 ms with either config and p99 4.3–4.4 ms (4.4–4.5 ms before). One run in four with the upstreams had a p99 of 43 ms, from a few slow requests; none of the previous config's did, so watch the tail in Experiment 2. With Kong's newer DNS client, which the stack now uses, three runs after a warm-up gave p50 3.72–3.77 ms and p99 4.5–4.6 ms, with one more run at 38 ms.

For the API (#25), measured the same way: a client inside the compose network sent `GET /v1/me` with a real Firebase ID token at 20 requests/s for 20 s, once directly to the API and once through Kong, two runs each (all 200s):

| Path | p50 | p90 | p99 |
| --- | --- | --- | --- |
| Directly to the API | 0.63–0.64 ms | 0.70–0.72 ms | 0.79 ms |
| Through Kong | 1.37–1.38 ms | 1.50–1.51 ms | 1.73–1.76 ms |

So Kong adds about 0.75 ms at the median and under 1 ms at p99, and all 1,209 requests in `kong_kong_latency_ms{service="api"}` spent 1 ms or less in Kong. Use `service="api"` in the query above for the REST routes (`api-live` for the live feed, whose requests last as long as the connection).

## Scaling ingest and the API

```sh
docker compose -f infra/docker-compose.yml --profile app up -d --wait --scale ingest=2 --scale api=2
```

Run it again with other counts to scale up or down. Give `--scale` for every service you've scaled: without it (and in `make up`), compose goes back to one instance. Neither service publishes a port, so instances don't clash, and nothing else needs editing:

- **Kong** sends each service to an upstream (`kong/kong.yml`) whose target is the compose service name. Kong resolves it to one address per container and re-resolves every 5 s (`KONG_RESOLVER_VALID_TTL`, with Kong's newer DNS client), so a new instance gets traffic within about 10 s. Telemetry and the REST routes are spread round-robin; a new live-feed connection goes to the API instance holding the fewest (`least-connections`). Kong's worker processes (one per CPU) each balance their own share of requests and count their own connections, so the spread is even overall but not exact. `api` and `api-live` still retry a failed request once (`retries: 1`).
- **Health checks.** Kong probes `/healthz` on each address every 5 s, on the port it proxies to (8081 or 8082; Kong can't probe another port, and doesn't route `/healthz`). Two failed probes in a row, or two connection failures or timeouts on proxied requests, take an address out of the rotation; one good probe puts it back. A 500 or 503 doesn't count against an instance.
- **Prometheus** finds every instance through DNS, as jobs `ingest` and `api`. `sum()` their counters.

To check that every instance is in Kong's upstreams and healthy (Kong reports an upstream once it has proxied a request through it):

```promql
kong_upstream_target_health{state="healthy"} == 1
```

This gives one series per upstream (`ingest.upstream`, `api.upstream`, `api-live.upstream`) and address. To check Prometheus scrapes every instance: `up{job=~"ingest|api"}`.

Scaling down while traffic flows: compose stops an instance, which finishes its in-flight requests, and Kong stops sending to it once its address fails a probe or the next DNS answer drops it. 150 telemetry requests sent through Kong while ingest went from three instances to two all reached ingest. A request can still fail in a narrow race: Kong retries a request that couldn't connect, but not a POST it had already sent on a reused connection the instance was just closing, which gets a `502`.

**Caveats:**

- **Caches are per instance.** Ingest reloads the device registry every `INGEST_REGISTRY_REFRESH` (30 s), and the API its staff list and device and ward directory every 30 s, each instance on its own timer. For up to 30 s after a change, instances can disagree: a newly registered device may be accepted by one ingest instance and refused by another, and a removed staff member may still be let in by one API instance. While the database is down, ingest keeps its last registry for up to `INGEST_REGISTRY_MAX_AGE` (5 minutes), then fails closed: every frame gets `503`, with `Retry-After` set to `INGEST_REGISTRY_REFRESH` (`ingest_frames_rejected_total{reason="registry_stale"}`), until a reload succeeds, so a device removed or reassigned during an outage isn't accepted for its old patient (#84).
- **A live-feed subscription lives on one API instance.** Every instance reads every event from Kafka, so any one can serve any subscription, but a client that reconnects (after an instance stops, say) may reach another instance, so a client must authenticate and subscribe again after every reconnect.
- **Kong's rate limits are per Kong node** (`policy: local`). There's one node here; scaling Kong would multiply every limit by the number of nodes.
- **After ingest or the API has been gone for minutes** (scaled to 0, stopped, or crashed) while Kong kept running, Kong may proxy to the instances but not report them healthy (#75). `make up` avoids this at startup by recreating Kong last; after an outage, recreate it by hand: `docker compose -f infra/docker-compose.yml up -d --force-recreate --no-deps --wait kong`.

**A recreated container** (for example by `docker compose -f infra/docker-compose.yml --profile app up -d --build` after a code change) gets a new IP. Kong picks it up within about 10 s, without a restart (#44). With one instance, requests can get `503` while the old container stops and the new one starts (for 9 s in one of five tests; the other four lost at most one request). A container out of DNS for longer than about 5–10 s (stopped, crashed, or slow to be recreated) can come back up to 30 s late: once a lookup finds no container with the name, Kong's balancer empties the upstream and looks again only after a fixed 30 s. Stopping the API for 8 s cost nothing extra; stopping it for 20 s gave 16 s more of `503` after it was healthy. Kong's newer DNS client, which the stack uses, covers the shorter gaps by serving its last answer for 5 s more (`KONG_RESOLVER_STALE_TTL`); with the older client, the default, any lookup during a gap triggered the 30 s wait. To check a recreate while Kong keeps running (add your `--scale` flags if you've scaled, or this goes back to one instance of each):

```sh
docker compose -f infra/docker-compose.yml --profile app up -d --force-recreate --no-deps --wait ingest api
( key=$(sed -n 's/^SIM_FLEET_API_KEY=//p' infra/.env)
  for i in $(seq 10); do
    curl -s -o /dev/null -w "%{http_code} " localhost:8000/v1/me
    printf 'apikey: %s\n' "$key" | curl -s -o /dev/null -w "%{http_code}\n" -X POST -H @- \
      -H "Content-Type: application/x-protobuf" --data-binary x localhost:8000/v1/telemetry
    sleep 1
  done )
```

Each line should read `401 400` within 10 s of the containers being healthy: the API's reply to a missing token, then ingest's to a malformed frame. Anything else means Kong isn't reaching the new container yet: `502` or a dropped connection (`000`) while it still sends to an old address, `503` while the upstream has no healthy address. The key goes to curl on its standard input (`printf` is a shell builtin), so it never appears in a command line, and the subshell keeps it out of your shell.

## Stored telemetry and alerts

`persist` consumes the `telemetry` topic in its own consumer group, so a slow database or a backlog never delays the stream workers (#6). It writes frames to the `telemetry` hypertable in batches of up to `PERSIST_BATCH_SIZE` (default 1,000), one multi-row insert each.

It also stores every alert from the `alerts` topic in the `alerts` hypertable, for `GET /v1/patients/{id}/alerts` (#39), in a second consumer group, `persist-alerts` (`PERSIST_ALERTS_GROUP`). That group also starts at the oldest alert Kafka still has, so its first start stores the topic's last 7 days. The points below hold for both, with these differences:

- **Deduplication:** a redelivered alert matches an existing row on `(alert_id, sent_at)`, the alert's ID and its triggering frame's `sent_at`, and is skipped. A retried detection gives the same alert a new `detected_at`; the first one stored is kept.
- **Validation:** an alert needs the workers' ID format, a valid patient ID, a metric, severity and whole-second window the workers raise, finite values, `sent_at` and `detected_at` within the last 30 days and no more than `PERSIST_MAX_SKEW` ahead of the server's clock, and `detected_at` no more than twice `PERSIST_MAX_SKEW` before `sent_at` (the device's clock may be ahead of ingest's, and the workers' behind it). Rows are kept for 30 days by `sent_at`, so a disconnect alert, whose `sent_at` is the device's last frame, goes when that frame's would.
- **Only the workers' alerts are stored,** and only they are shown on the live feed or pushed to phones. The workers sign each alert (its `mac`, an HMAC under a key derived from `LOG_HASH_KEY`), and persist, the API's live feed and the alert service each skip an alert whose signature doesn't match, counting it (`persist_alert_records_invalid_total{reason="bad_signature"}`, `api_live_records_invalid_total{topic="alerts",reason="bad_signature"}`, `alerts_bad_signature_total`; the `UnsignedAlerts` alert). The live feed sends alerts to clients without their `mac`.
  - **What it protects against:** a Kafka user that can produce to the topic but doesn't hold `LOG_HASH_KEY`, such as a leaked Kafka password. It doesn't protect against anyone holding the key: every service has it (ingest and the API too, for log hashes), and so does anyone looking up hashes in the logs (see [docs/logging.md](../docs/logging.md)). Only the `workers` and `integration-tests` Kafka users may write the topic (see [Kafka security](#kafka-security)), so forging an alert takes both.
  - **The key must match.** The workers and the three readers need the same `LOG_HASH_KEY`. If a reader has one and the workers don't, or a different one, every alert is skipped there and `UnsignedAlerts` fires. A reader without one logs a warning, takes alerts unchecked, and reports 0 on `persist_alert_signatures_checked`, `api_live_alert_signatures_checked` or `alerts_signatures_checked` (the `AlertSignaturesNotChecked` alert). Rotating the key skips alerts signed with the old one that are still waiting in the topic.
  - **`make test-integration` fires `UnsignedAlerts`** once: a persist test produces an unsigned alert to check it's skipped.
- **Metrics** are named `persist_alert_*` rather than `persist_*`, e.g. `persist_alert_rows_inserted_total` and `persist_alert_backlog_records`.

- **No frame is lost or stored twice.** Offsets are committed only after a batch is stored, so a crash or restart redelivers the uncommitted frames. A redelivered frame matches an existing row on `(device_id, seq, sent_at)` and is skipped (counted in `persist_rows_duplicate_total`). `sent_at` is stored to the microsecond.
- **A database outage pauses storage, not ingest.** Failed inserts are retried with backoff, up to 5 s apart, until they succeed, and the backlog grows meanwhile (`persist_backlog_records`, the consumer group's lag). Once inserts have kept failing for `PERSIST_UNHEALTHY_AFTER` (2 minutes), `/healthz` returns `503`, so the container shows as unhealthy (#84); it's healthy again after the next insert succeeds.
- **One bad record can't stop storage.** Anything that can produce to the topic is checked, not only ingest: every record gets ingest's frame validation (IDs, vitals ranges, `sent_at` within 5 minutes of its `ingested_at`), and `ingested_at` must be within the last 30 days. Invalid records are skipped and counted by reason (`persist_records_invalid_total`). If the database still rejects a batch's data, its frames are inserted one at a time and only the rejected ones are skipped (`reason="rejected_by_database"`).
- **Scaling:** `docker compose --profile app up -d --scale persist=N`. Instances share the 12 partitions. Persist publishes no port, so instances don't clash and nothing needs editing; Prometheus discovers every instance through DNS, as job `persist`. Give `--scale persist=N` again on every `up`, since without it (and in `make up`) compose goes back to one instance. Prometheus finds a new instance within its 15 s DNS refresh, so wait that long after scaling before running `make test-integration`, which counts only the instances Prometheus knows of. Each instance reports the whole group's backlog, so read it with `max(persist_backlog_records)`, not `sum()`.
- **Compression and retention** (migration `000002`): a day-long chunk moves to TimescaleDB's columnstore (compressed, segmented by `patient_id`) one day after it ends, and raw telemetry is dropped after **30 days**.
- **Metrics:** `persist_rows_inserted_total` (insert rate), `persist_batch_duration_seconds` (insert plus offset commit), `persist_batch_size`, `persist_backlog_records` and `persist_kafka_group_errors_total` (consumer group sessions lost or refused, #14).

## Sliding windows

The stream workers consume the `telemetry` topic in the `workers` consumer group and add every vital of each frame to its patient's window in Redis: one sorted set per patient and vital, `window:{<patient_id>}:<heart_rate|spo2|temperature>`. A member is `<device_id>|<seq>|<sent_at in ns>|<value>`, scored by when the frame arrived in microseconds.

- **Windows follow ingest's clock, not the device's.** A reading's arrival time is the frame's `ingested_at`, capped at the worker's clock. `sent_at` may be up to 5 minutes off, so ordering by it would let one device with a wrong clock trim its patient's real readings. Each write drops readings that arrived more than `WORKERS_WINDOW` (default 60 s, at most 10 m) before it. A window holds at most 20 readings per second of its length (1,200 at 60 s), keeping the newest; a patient sending faster than that per vital gets a shorter window, counted in `workers_window_cap_trimmed_total`. Keys expire after twice the window length without a write.
- **No frame is skipped.** Offsets are committed only after a batch is in Redis, so a crash or restart redelivers the uncommitted frames. A redelivered frame writes the same members again and changes nothing (counted in `workers_frames_duplicate_total`; the count is approximate, since a retried write also counts as duplicates). `sent_at` is part of a frame's identity, as in storage, because the simulator restarts `seq` at 1.
- **Windows survive restarts.** They live only in Redis (append-only persistence), so a restarted or rescheduled worker carries on where another left off. If no worker writes for longer than twice the window, idle keys expire, and windows refill from the frames replayed after the outage.
- **A new consumer group starts at the newest frame.** Windows are about live vitals, so a first start doesn't replay the topic; after that, workers resume from the group's committed offsets. If a committed offset has fallen out of the log, they resume at the oldest frame left. If the broker lost data at a point the client can't locate, they rewind one minute rather than re-reading the whole topic (persist re-reads it, since storage deduplicates).
- **A Redis outage pauses the windows.** Failed writes are retried with backoff, up to 5 s apart, and the backlog grows meanwhile (`workers_backlog_records`, `workers_redis_errors_total`). A worker retrying a batch also holds up rebalancing, so a worker that joins or leaves during the outage waits up to a minute for its partitions. Invalid records are skipped and counted by reason (`workers_records_invalid_total`), with the same checks as persist except that `ingested_at` must be within the topic's 7-day retention.
- **Scaling:** `docker compose --profile app up -d --scale workers=N`. Instances share the 12 partitions. Read the backlog with `max(workers_backlog_records)`.
- **Metrics:** `workers_frames_windowed_total`, `workers_frames_duplicate_total`, `workers_records_invalid_total`, `workers_redis_errors_total`, `workers_window_cap_trimmed_total`, `workers_consume_delay_seconds` (from `ingested_at` until a worker polls the frame), `workers_batch_duration_seconds` (Redis write plus offset commit), `workers_batch_size`, `workers_backlog_records`, `workers_kafka_group_errors_total` (consumer group sessions lost or refused, #14) and `workers_backlog_errors_total`.

To look at a patient's heart-rate window:

```sh
docker compose -f infra/docker-compose.yml exec redis redis-cli ZRANGE 'window:{sim-pat-00001}:heart_rate' 0 -1 WITHSCORES
```

## Alert rules

After writing a batch to the windows, the workers evaluate every frame against its patient's thresholds and publish a `pulsesync.v1.Alert` to the `alerts` topic, keyed by `patient_id`, for each new condition. Offsets are committed only after the alerts are acknowledged by Kafka.

- **Thresholds** come from the `thresholds` table. The workers reload them as soon as the API announces a change (Postgres `NOTIFY thresholds_changed`, sent in the same transaction as the edit; `workers_thresholds_notified_total`), and every `WORKERS_THRESHOLDS_REFRESH` (30 s) in case a notification was missed. A failed reload keeps the previous rules. Each worker saves the rules it loads to Redis (`thresholds:last-loaded`), and one that starts while the database is down starts from that copy, logging when it was loaded, until a reload succeeds (#84). A copy older than `WORKERS_THRESHOLDS_CACHE_MAX_AGE` (24 h), or with a row the table's constraints wouldn't allow, isn't used; with no usable copy the worker won't start. `WorkersThresholdsRefreshFailing` fires while reloads fail. Every vital must have a default CRITICAL rule, or the workers won't start (and a reload is rejected); rows that can't be evaluated (an unknown metric or severity, or a window longer than `WORKERS_WINDOW`) are skipped and logged as errors. Rows with neither `patient_id` nor `ward` are the global defaults. A ward's row (#46) with the same metric, severity and `window_seconds` replaces the default for every patient on that ward, and a patient's row replaces either; a skipped ward or patient row leaves the rule below it in force. The workers reload when a patient joins or changes ward too, so a moved patient is judged by the new ward's rules within about a second. Migration `000003` seeds:

  | Metric | Severity | Rule | Alert below | Alert above |
  | --- | --- | --- | --- | --- |
  | SpO2 | CRITICAL | instant | 90 % | |
  | SpO2 | WARNING | 30 s average | 94 % | |
  | Heart rate | CRITICAL | instant | 40 bpm | 150 bpm |
  | Heart rate | WARNING | 30 s average | 50 bpm | 120 bpm |
  | Temperature | CRITICAL | instant | 35 °C | 39.5 °C |
  | Temperature | WARNING | 60 s average | 36 °C | 38 °C |

- **Instant rules** check each reading; **windowed rules** check the average of the readings that arrived in the window ending at the frame, once those readings span at least 80% of it. A windowed rule longer than `WORKERS_WINDOW` can't be evaluated and is skipped with a warning. Bounds are exclusive: a reading equal to a bound doesn't alert.
- **One alert per condition, never none.** The first breach opens the condition: Redis key `alert:{<patient_id>}:<metric>:<severity>:<window>` holds its alert ID, marked `pending` until Kafka acknowledges the alert and `sent` after. Later breaches are suppressed (`workers_alerts_suppressed_total`) and keep the condition open; it closes `WORKERS_ALERT_CLEAR_AFTER` (60 s) after the last breaching frame.
  - **A closing condition is announced (#36).** The sorted set `alert-conditions` holds each open condition's close time on Redis's clock, moved on by every breach. Every 250 ms each worker takes the conditions past their close time (marking them `closing`, so only one worker has each), publishes a `pulsesync.v1.AlertCleared` per condition to the `alert-clears` topic, keyed by `patient_id`, then deletes the condition. It names the condition's latest `alert_id` and its patient, metric, severity and window. A worker that dies part way, or whose publish is stuck, is replaced after 15 s, so every close a worker takes is published at least once; a repeat has the same `alert_id`. A breach after the close time but before a worker gets there opens a new condition, and the worker handling the breach publishes the old one's clear apart from the new alert, so it never holds the alert up, and only once: if that fails, clients still end up right, since the new alert replaces the condition. Conditions opened before #36 have no close time in `alert-conditions` until their next breach, so one that closes without another expires with its key, unannounced; the API forgets it after its lookback. The condition key outlives its close time by an hour, so the clear can name the alert even if every worker is down for a while. Closes go to a topic of their own, so the alert service never treats one as an alert. A script touches both the condition key and `alert-conditions`, so the workers need a single Redis, not Redis Cluster.
  - **A lasting condition alerts again** every `WORKERS_ALERT_RENOTIFY` (5 min), with a new alert ID, so a stuck or worsening condition is never silent for long.
  - **A lost alert is replaced.** If a worker dies or shuts down before Kafka acknowledges an alert, the condition stays `pending`; the next breach more than 15 s later (on Redis's clock, which every worker shares) takes it over and publishes its own alert.
  - **A redelivered trigger repeats its alert.** The alert ID is an HMAC (keyed with a key derived from `LOG_HASH_KEY`) of the patient, rule and triggering frame, so if that frame is delivered again (a restart before the commit), the same alert is published again with the same ID, and the alert service (#10) drops the repeat. Without `LOG_HASH_KEY`, each worker uses a random key and a redelivery to another worker may reach caregivers twice; rotating it has the same effect for frames redelivered across the change.
  - **One case still loses an alert.** If the breach is transient (a single critical reading, with no later breach to take the condition over), its worker crashes after claiming the condition but before Kafka acknowledges the alert, and the batch is redelivered more than `WORKERS_ALERT_MAX_AGE` (30 s) later, the trigger is too old to alert and the condition expires unpublished. A crashed worker's partitions normally move within about 2.5 s (the 2 s session timeout and the rebalance), well inside that, though a rebalance also waits for the other workers to finish their batches in hand (see [Kafka topics](#kafka-topics), **Failover**).
- **No alerts from a backlog.** A frame that arrived more than `WORKERS_ALERT_MAX_AGE` (30 s) before a worker evaluates it (after an outage, or while a batch's steps were retrying) still updates the windows but raises no alert (`workers_frames_late_total`).
- **Alerts carry** the reading (or the window's average), the threshold crossed, the severity, the window for windowed rules, and the frame's `sent_at`, `ingested_at`, `consumed_at` and `detected_at`.
- **Metrics:** `workers_alerts_total{metric,severity}`, `workers_alert_clears_total{metric,severity}`, `workers_alert_close_errors_total`, `workers_detect_delay_seconds` (from `consumed_at` to `detected_at`), `workers_alert_produce_errors_total`, `workers_rules` (the global defaults plus the merged rules of each patient whose rules differ, so it grows with the patients on wards with rules of their own) and `workers_thresholds_refresh_errors_total`.

To watch the alerts topic:

```sh
docker compose -f infra/docker-compose.yml exec kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka-1:9095,kafka-2:9095,kafka-3:9095 --command-config /etc/kafka/pulsesync/admin.properties --topic alerts
```

(Values are Protobuf-encoded; the opt-in [Kafka UI](#kafka-ui) shows them too.)

## Heartbeat detection

The stream workers flag devices that stop sending (#13):

- **Last seen.** For each device in a batch, its newest frame's arrival (`ingested_at`, capped at the worker's clock, as for the windows) goes into the Redis hash `device:{<device_id>}`, along with the patient and the frame's `sent_at`. The sorted set `device-heartbeats` holds when the sweep next has to look at each device, on Redis's clock: `WORKERS_HEARTBEAT_TIMEOUT` (5 s) after the worker wrote its last frame. A frame that arrived before the recorded one (from a backlog or a redelivery) changes nothing.
- **Sweep.** Every `WORKERS_HEARTBEAT_INTERVAL` (1 s), each worker takes the devices that are due, by now and by the time the workers have caught up to (see **Lag** below), marking them `taken` and moving them 2 s on, so only one worker has each. No worker is in charge and the sweep isn't split by partition, so killing workers doesn't stop detection; a worker that dies part way is replaced after 2 s, which keeps detection within 10 s (a sweep that's only slow may publish a device's status and alert twice, under the same alert ID, which the alert service drops). A device whose state can't be parsed is deleted and logged, and starts afresh with its next frame. For a device newly silent, the worker publishes a `DeviceStatus` (`DISCONNECTED`, `last_seen_at`, `detected_at`) to `device-status`, keyed by `device_id`, and an `Alert` with metric `METRIC_DEVICE_CONNECTION`, severity `WARNING`, the seconds of silence as its value and the timeout as its threshold, to `alerts`. Then it marks the device `down`, keeping the alert's ID. The alert service delivers that alert like any other. At 1 frame/s a device is flagged about 6–8 s after its last frame: the timeout, up to a sweep interval, and the 1 s the caught-up time trails now.
- **Renotify.** A device that stays silent alerts again every `WORKERS_ALERT_RENOTIFY` (5 min), with a new alert ID, as a lasting condition does. That also keeps it in the API's open alerts. A device silent for 24 hours is forgotten and stops alerting; the API's open alerts drop it after their lookback.
- **Reconnect.** The first newer frame from a `down` device (or one a sweep has taken) publishes `ONLINE` to `device-status` and an `AlertCleared` to `alert-clears` for the silence's latest published alert, and for an alert a sweep was still publishing (which may fail, leaving the earlier one open), along with that batch's alerts and before its offsets are committed. Until that publish is recorded, a redelivered frame announces it again.
- **Ordering.** Different workers can publish one device's changes, so they can arrive out of order or more than once. Keep the status with the latest `last_seen_at`, and on a tie the `DISCONNECTED` one. Alert IDs are HMACs of the device, patient, last arrival and alert number, so a sweep retried after a failure publishes the same ID again. Disconnect alerts have no `consumed_at`, and their `sent_at` and `ingested_at` are the last frame's, so in `alert_hops` their latency includes the silence; `make alert-timeline` skips them unless asked for one by ID.
- **Lag (#100).** A device's frames may still be on the `telemetry` topic when the workers are behind: a worker crashed and its partitions wait out the 2 s Kafka session timeout and the rebalance, the workers restart, or Redis is slow. So the sweep doesn't go by now, but by the time the workers have caught up to. Every second, each worker lists which offset each partition had reached 1 s ago, and keeps the listings it can't yet pass for up to `WORKERS_HEARTBEAT_MAX_LAG`. The caught-up time is the newest listing the `workers` group has committed past on every partition: the workers commit only after recording a batch, so every frame from before it is recorded. While the workers keep up with a lag, it trails now by that lag. If they're stuck, or the check fails, it stays where it was. A commit that fails is retried within a second, even if its partition gets no more frames. While it stands still, no device is flagged or renotified, so lag raises no false disconnects, but real ones aren't announced either: a device that really went silent meanwhile is flagged as soon as the workers catch up, its detection delay being the silence's timeout plus the lag (`workers_disconnect_detect_delay_seconds` includes it). The wait is capped at `WORKERS_HEARTBEAT_MAX_LAG` (30 s; at least 10 s, well over the time a crashed worker's partitions wait): further behind than that (a stuck partition, commits failing, a flood of one device's frames), the sweep goes by that long before now. It then risks false alarms for devices whose frames are still waiting, rather than staying silent about real disconnects for as long as the lag lasts; each such sweep counts in `workers_heartbeat_lag_fallbacks_total` (including a worker's first sweeps, if its first check found the workers behind), and a warning is logged at most once a minute. `workers_heartbeat_caught_up_lag_seconds` shows how far the caught-up time trails now (normally about 1 s; measured from the worker's start until a check first finds the workers caught up), `workers_heartbeat_caught_up_errors_total` counts failed checks, and `workers_commit_errors_total` failed offset commits. Each alerts, and the lag and the rest are on the stack overview dashboard (see [Monitoring alerts](#monitoring-alerts)).
- **False alarms.** A frame stamped by ingest more than 1 s before an earlier-offset frame on the same partition (clocks or produce retries out of step by over a second) can be missed by the check, and its device flagged, then put `ONLINE` again when the frame is consumed. The check compares Kafka's timestamps (ingest's clock) with Redis's, so run NTP on every host: a Redis clock behind ingest's by d narrows the margin against false alarms by d, and ingest instances must agree within the 1 s slack.
- **New partitions.** A partition added to `telemetry` holds the caught-up time back from its first frame until the workers' consumer finds it (up to Kafka's 5 min metadata refresh), and so for up to `WORKERS_HEARTBEAT_MAX_LAG`.
- **Limits.** The alert is per patient (metric, severity and no window), so if two of one patient's devices fall silent at once, their alerts replace each other in the API's open alerts. The scripts touch both a device key and `device-heartbeats`, so the workers need a single Redis, not Redis Cluster.
- **Metrics:** `workers_device_disconnects_total`, `workers_device_reconnects_total`, `workers_disconnect_detect_delay_seconds` (from `last_seen_at` to `detected_at`: the measure for Experiment 3), `workers_heartbeat_errors_total`, `workers_heartbeat_caught_up_lag_seconds`, `workers_heartbeat_caught_up_errors_total`, `workers_heartbeat_lag_fallbacks_total` and `workers_commit_errors_total`. Disconnect alerts and their clears count in `workers_alerts_total` and `workers_alert_clears_total` under `metric="device_connection"`.


## API

The `api` service, reached through Kong at `http://localhost:8000`, serves the REST API and the live feed the dashboard and mobile app use; [`api/openapi.yaml`](../api/openapi.yaml) documents every endpoint and the live feed's protocol.

- **Who can use it.** Every request needs a Firebase ID token from project `FIREBASE_PROJECT_ID` (`pulsesync-48c25`), as `Authorization: Bearer <token>`, from a user in the `staff` table. No token, or an invalid or expired one, gets 401; a valid token from anyone else gets 403; 503 means Google's keys couldn't be fetched, so the token couldn't be checked (retry; don't sign the user out). Tokens are checked against Google's public keys, so the API needs no service account. **Viewers** can read everything and stream live data; **clinicians** can also edit thresholds. The staff list is reloaded every 30 s, so a removed user loses access within that (live connections are closed at their next 30 s ping).
- **Adding a user.** Create them in the Firebase console (Authentication → Users), copy their UID, then:

  ```sh
  make seed-staff STAFF_UID=<Firebase UID> STAFF_EMAIL=nurse@example.com STAFF_ROLE=clinician  # or viewer
  ```

  To turn off public sign-up, so only accounts you create can sign in, uncheck "Enable create (sign-up)" under Authentication → Settings → User actions; the allowlist refuses anyone else anyway.
- **Trying it with curl.** Get an ID token (valid for an hour) for a user; the script prompts for the password and the web app's API key, and prints the user's UID:

  ```sh
  scripts/firebase-token.sh nurse@example.com ~/.cache/pulsesync/token
  curl -H "Authorization: Bearer $(cat ~/.cache/pulsesync/token)" localhost:8000/v1/patients/sim-pat-00001/thresholds
  ```

- **Thresholds.** `GET /v1/patients/{id}/thresholds` returns the rules in force for a patient, each marked `override`, `ward` or `default`: for each metric, severity and window, the patient's override, else their ward's default, else the global default (#46). Clinicians set a ward's defaults with `PUT /v1/wards/{ward}/thresholds/{metric}/{severity}` (the ward must have a patient) and remove them with `DELETE`; `GET /v1/wards/{ward}/thresholds` and `…/thresholds/changes` read them and their audit trail. A patient who joins or changes ward is judged by the new ward's defaults within about a second: a trigger on `patients` sends the same notification as an edit. `PUT /v1/patients/{id}/thresholds/{metric}/{severity}` with `{"min_value": …, "max_value": …}` overrides a default rule for that patient, keeping its window; both bounds are required (`null` for none), since an override replaces the default's bounds entirely. `DELETE` on the same path restores the default. Every change is recorded in `threshold_changes` (`GET …/thresholds/changes`), with the editor's UID, role and email (only if Firebase verified it); the records are kept even if the patient or the staff row is deleted. Changes reach the stream workers within about a second.
- **History.** `GET /v1/patients/{id}/telemetry?from=&to=` returns each vital's average, minimum and maximum per time bucket, chosen to give at most 1,500 points (24 h: 1-minute buckets; 86,400 frames in about 65 ms). Buckets start at `from`. At most two history queries run at once, so long ranges can't take every database connection; a request that can't start one within 5 s gets 503 `busy`.
- **Push alert recipients (#9).** The mobile app (and a browser, for web push) registers its FCM token with `POST /v1/me/fcm-tokens` `{"token": …, "platform": "android"|"ios"|"web"}` each time it starts and whenever Firebase issues a new one, and unregisters it with `DELETE /v1/me/fcm-tokens` `{"token": …}` on sign-out. `PUT /v1/me/follows` `{"patient_ids": […], "wards": […]}` replaces what the user follows (`GET` reads it back); unknown patients, and wards with no patients, are refused. Any staff member can do this for themselves. The alert service (#10) asks `internal/recipients` for a patient's recipients: the tokens of everyone following the patient, or the ward they're in when the alert is raised, skipping tokens not registered for 60 days, and removes the tokens FCM rejects. The alert service also deletes tokens not registered for 60 days, at startup and every hour (`alerts_tokens_purged_total`), so a token from an uninstalled app doesn't stay in the database for good (#42). A token re-registered by another user moves to them; each user keeps their 10 most recent tokens; leaving staff deletes a user's tokens and follows at once.
- **Offboarding (#42).** To remove someone, delete their `staff` row (`DELETE FROM staff WHERE uid = '<Firebase UID>'`). Within the 30 s staff reload, every API instance refuses their requests with 403, and their live connections close at the next ping after that, within about a minute. The delete cascades to their FCM tokens and follows straight away, so alerts raised after it push nothing to their phones; one already being dispatched looked up its recipients before the delete and can still reach them for up to 30 s. Their alert receipts stay until the retention rule on #22, and their threshold edits keep their UID, role and email in `threshold_changes` by design.
  - **Disabling the account in Firebase isn't enough.** The API checks ID tokens against Google's public keys and has no service account, so it can't see that an account is disabled. A disabled user's current ID token keeps working until it expires, up to an hour later. Their phone keeps getting pushes until the staff row is deleted, or until their token goes 60 days without being registered (which a disabled user can't do) and is purged. Delete the staff row as well. This was decided on #42, to keep the API free of a service account.
- **Alert receipts (#52).** The mobile app reports when each alert reached the phone, the `received_at` hop for Experiment 1, with `POST /v1/me/alert-receipts` `{"receipts": [{"alert_id": …, "received_at": "2026-11-16T09:30:00.250Z", "delivery": "foreground"|"background"}]}`, up to 100 at a time.
  - The first `received_at` per user and alert is kept in `alert_receipts`, and repeats are ignored: the app's background handler and the app itself can both report one.
  - A receipt whose ID can't be an alert ID (32 hex characters) is ignored, and the batch still gets 204. The app drops a batch answered 400 or 422 for good, so 400 is only for a malformed body.
  - `received_at` is the phone's clock, so keep the phone's automatic time on for experiment runs. `delivery` says whether the push reached the running app or FCM's background handler; analyse the two separately.
  - To read one alert's receipts with the rest of its timeline: `make alert-timeline ALERT_ID=<id>` (see [Alert latency](#alert-latency)).
  - Each user can add at most 2,000 receipts an hour; over that the batch gets 429 with `Retry-After`, and the app tries again later. A `received_at` more than 7 days before, or 5 minutes after, the server's clock is ignored.
  - Receipts are personal data about staff (when each person's phone got each alert) and aren't deleted yet, even when someone leaves staff. Clear them after an experiment; a retention rule is tracked on #22.
- **Live feed.** `GET /v1/live` upgrades to a WebSocket that sends a subscriber's patients' telemetry, alerts (once per `alert_id`), closed alert conditions and device status as protojson `pulsesync.v1.LiveEvent`s. The client authenticates with its first message, not a header or the URL: browsers can't set headers on a WebSocket, and Kong logs URLs. Browsers may connect only from `API_LIVE_ORIGINS` (the dashboard's dev server, `localhost:5173`, by default). Each API instance reads the topics itself, without a consumer group: telemetry and device status from the newest record.
  - **Open conditions on subscribe (#36).** The ack to every `auth` and `subscribe` lists the latest alert of each of the covered patients' open conditions (`open_alerts`), and every event after it is newer. A later `alertCleared` with the same `alert_id` closes a condition, and a later `alert` for the same patient, metric, severity and window replaces it. So a client that connects, or reconnects, mid-condition starts with the right state, and doesn't need its own copy of the workers' clear rule.
  - **How the API knows them.** Each instance keeps the open conditions in memory, built from the `alerts` and `alert-clears` topics. At startup it reads both from `API_ALERT_RENOTIFY` + `API_ALERT_CLEAR_AFTER` + 1 minute ago (7 minutes; compose passes the workers' `WORKERS_ALERT_*`, which they must match), and serves only once it has caught up, or after 30 s; records from before startup only rebuild the state and aren't sent to clients. That's far enough back: an open condition has had a breach within the clear time, and alerts again on a breach a renotify time after its last alert, so its latest alert is always inside that window. A condition with no alert within that window is dropped, in case its clear was lost. Kafka keeps no order between the two topics, so the API also remembers the alerts cleared within that window: an alert read after its own clear leaves its condition closed, and if live, is followed by the clear again. A clear that doesn't match a condition's latest alert (for a condition a newer alert reopened, or one the API no longer holds) is still sent, and clients ignore it; a repeated clear isn't (`api_live_records_invalid_total{topic="alert-clears",reason="repeated"}`). Whether a record is from before startup is decided by its offset, not its timestamp, and the API dates each record by when it read it (one from before startup by its timestamp, but no later than now), so a producer's clock can't keep a condition open or drop it early. The longest `API_ALERT_RENOTIFY` allowed, 24 h, makes the startup read cover about 25 hours of alerts.
  - **Why this design.** Reading the workers' Redis keys instead would give the API Redis credentials and a dependency on the workers' internal format, and the keys hold only alert IDs, not the alerts. A table the workers write would add a database write to the alerting path. The topics already carry everything, and every API instance reads them anyway.
- **Metrics:** `api_requests_total{route,code}`, `api_request_duration_seconds` (not for `/v1/live`, whose requests last as long as the connection), `api_auth_failures_total{reason}`, `api_threshold_edits_total{action,outcome}` (`conditional`; refused as `stale`, 409, or `unconditional`, 400: an edit sent without the expected values, #76; an edit that's also invalid otherwise gets that other 400 and isn't counted; every series starts at 0), `api_registry_changes_total{action}`, `api_alert_receipts_total{result}` (`stored`, `repeat`, `ignored`, `capped`), `api_alert_receive_delay_seconds{delivery}` and `api_alert_end_to_end_seconds{delivery}` (see [Alert latency](#alert-latency)), `api_alert_hop_negative_total{hop}`, `api_live_connections`, `api_live_events_sent_total{type}`, `api_live_delay_seconds` (from `ingested_at` to a live event being queued) and `api_live_closed_total{reason}`.

## Alert delivery

The `alerts` service (#10) consumes the `alerts` topic and pushes each alert through Firebase Cloud Messaging's HTTP v1 API to every registered token of the staff following the patient or their ward (#9, `internal/recipients`).

- **What a push says.** A data-only, high-priority FCM message, in the format the app expects (pulsesync-mobile's README, "Alert pushes"; #52), with no `notification` block. The app shows the alert itself, on its own channel, with the content hidden on a secure lock screen. The data keys:
  - `type`: `alert`;
  - `user_id`: the Firebase UID of the token's owner, since the app drops a push meant for anyone but the user signed in;
  - `alert`: a `pulsesync.v1.Alert` in Protobuf binary, base64, carrying only `alert_id`, `severity`, `metric` and the hops up to `dispatched_at` (for Experiment 1).

  There's no patient ID, value or threshold, because pushes pass through Google's servers (#42), so the app shows a generic alert ("Critical SpO₂ alert"). It will be able to fetch the details once the API serves alerts (#39). Google does see which vital alerted, and when each device got it. Every alert goes at Android priority `HIGH` and web push `Urgency: high`, warnings too, since a normal-priority data message can wait out Doze.
  - **iOS is best-effort.** A data-only push on iOS is a background push (APNs priority 5, as Apple requires). iOS throttles those and never delivers them to an app the user has force-quit. Reliable iOS alerts would need a visible push that the app's notification service extension rewrites. The app has no iOS build yet.
- **Hops.** Before pushing, the service records the alert's hop timestamps, `sent_at` to `dispatched_at`, in `alert_hops`, so its timeline can be read back with the phones' receipts (see [Alert latency](#alert-latency)). This is tried once and never holds up the pushes: if it fails, the alert is pushed anyway and counted in `alerts_hops_unrecorded_total`, and its receipts give no latency.
- **Once per alert.** After an alert's pushes, `alert-dispatched:{<alert_id>}` is set in Redis for `ALERTS_DEDUPE_FOR` (24 h), so an alert the workers republish, or Kafka delivers again, isn't pushed twice. Offsets are committed only after a batch's alerts are dispatched; a commit that fails is retried within a second until it succeeds or the partition moves to another instance. If the service stops between pushing and marking, the alert is pushed again, which beats not at all.
- **Old alerts aren't pushed.** A partition the group has never committed, as on a new group's first start, starts at the oldest alert Kafka still has, so an alert an instance took but didn't commit before the partition moved to another instance is still pushed by the next one (#119). Alerts detected more than `WORKERS_ALERT_RENOTIFY` plus a minute ago (6 min) are dropped instead, counted in `alerts_expired_total`, since pushing the topic's retained alerts would only alarm people about the past, and a condition that lasts alerts again within that time. Alerts left waiting longer, by an outage of the service or of the Redis or database it needs, or behind pushes slowed by FCM (up to 30 s each), are dropped the same way rather than pushed late, and so are all alerts if the service's clock runs that far ahead of the workers'. `AlertsExpired` fires on any of these. An alert without `detected_at` is skipped as invalid, since it could never be too old. The consumer lag counts the alerts not yet committed, the retained ones included until a new group has gone through them, but a partition with no commit yet counts only while it's assigned, so during a rebalance it reads 0.
- **Failures.** Overload and server errors (429, 5xx) are retried with backoff, honouring `Retry-After`. A token FCM reports as `UNREGISTERED`, `SENDER_ID_MISMATCH` or invalid (`INVALID_ARGUMENT` naming the token) is deleted. `THIRD_PARTY_AUTH_ERROR` (the project's APNs or web push credentials are missing) fails that push, counted as `platform_auth`, and keeps the token. Each alert's pushes stop after 30 s, counted as `timed_out`, so one failing recipient or an FCM outage can't hold up the alerts behind it; a condition that lasts alerts again every `WORKERS_ALERT_RENOTIFY` (5 min). Redis and database steps, except recording the hops, are retried until they succeed. A batch stops starting new alerts after 15 s and leaves the rest for the next poll, so it finishes inside the consumer group's 90 s rebalance timeout.
- **When FCM refuses the service itself** (401, 403 or 404 that isn't about a token: a revoked key, a missing role, a wrong endpoint), pushes are retried until the deadline, counted as `service_error`, and `/healthz` fails until a push succeeds, so the container shows as unhealthy.
- **The key.** Set `FCM_CREDENTIALS_FILE` in `infra/.env` to the absolute path of a Firebase service account's JSON key, outside the repo, and `make up`. See `infra/.env.example` for the role to give the account and how to make the key readable by the container (uid 65532) without opening it to everyone. The key must belong to `FIREBASE_PROJECT_ID`, or the service won't start. Without a key the service runs **dry**: it consumes, deduplicates and logs what it would send, `alerts_dry_run` is 1, and nothing reaches a phone. Alerts consumed in dry run are committed, so they aren't sent later when a key is added.
- **On GCP, the VM's service account instead of a key (#146).** Set `FCM_CREDENTIALS=adc` in `infra/.env` and leave `FCM_CREDENTIALS_FILE` unset. Create the VM with a service account you created that has only the "Firebase Cloud Messaging API Admin" role (`pulsesync-alerts` for `pulsesync-48c25`), **not the Compute Engine default account**, which usually has the project's Editor role, and with the full access scope, `--scopes=cloud-platform` ("Allow full access to all Cloud APIs" in the console), so the account's role is the only limit. The default access scopes don't include FCM: the service would start, but FCM would refuse every push. The service then gets short-lived access tokens from the metadata server, so no key is copied onto the VM. It must be asked for: without it the service never looks for Google's application default credentials, so a developer's gcloud login is never used, and with it a gcloud login (`authorized_user`) is refused. At startup, the service stops if no account is attached to the VM, if the account isn't one you created (`NAME@PROJECT.iam.gserviceaccount.com`; the default account is refused), if its project isn't `FIREBASE_PROJECT_ID` (the account's project, whichever project the VM is in), or if its token is refused with a 4xx other than 429. Setting both `adc` and a key in `FCM_CREDENTIALS_FILE` is an error too. Off GCP, `adc` also takes a service account key named by `GOOGLE_APPLICATION_CREDENTIALS`, but compose doesn't pass that on; use `FCM_CREDENTIALS_FILE` there.
  - **Every container on the VM can get these tokens, not only the alert service** (accepted for the presentation deployment). The metadata server answers any process on the VM, so a compromised ingest, API or other container could fetch FCM tokens for as long as it runs, and send any push it likes to the phones whose registration tokens it knows (any container with the database's credentials can read them), such as fake or flooding alerts. It can't read anything with them: the account has only the FCM role, so no patient data, database or other Google service. A token copied off the VM works from anywhere until it expires, within an hour. If a container is compromised, stop it and remove the account's role or disable the account; IAM changes take effect within minutes, not at once. The metadata server also gives every container the account's identity tokens and all of the VM's metadata, including its startup script, so **never put secrets in VM metadata or startup scripts**. A key file has none of this exposure: it's mounted only into the alerts container. **Close this before real patient data** (#22): let only the alerts container reach `169.254.169.254`, for example with a fixed address for it on its own compose network and a host firewall rule in the `DOCKER-USER` chain dropping every other container's traffic to that address, set up by the VM's startup script so it survives a reboot.
- **Scaling:** `docker compose --profile app up -d --scale alerts=N`. Instances share the 12 `alerts` partitions; alerts are keyed by patient, so each patient's alerts go to one instance at a time. The service publishes no port, and Prometheus discovers every instance through DNS, as job `alerts`. Give `--scale alerts=N` again on every `up`, since without it (and in `make up`) compose goes back to one instance. Each instance reports the whole group's lag, so read it with `max(alerts_consumer_lag)`, not `sum()`.
- **Settings:** `ALERTS_GROUP` (`alerts`), `ALERTS_BATCH_SIZE` (100), `ALERTS_DEDUPE_FOR` (`24h`; at least `WORKERS_ALERT_RENOTIFY` plus two minutes, or the service won't start), `ALERTS_ALERT_RENOTIFY` (compose sets it from `WORKERS_ALERT_RENOTIFY`; see above), `FCM_ENDPOINT` (FCM's; https only, or http to a loopback address for tests), plus `KAFKA_BROKERS`, `REDIS_*`, `DATABASE_URL` and `FIREBASE_PROJECT_ID`.
- **Metrics:** `alerts_dispatched_total{severity}`, `alerts_pushes_total{result}` (`sent`, `dry_run`, `token_invalid`, `failed`, `platform_auth`, `timed_out`, `service_error`), `alerts_batches_cut_total` (batches cut at their 15 s budget, the rest fetched again), `alerts_fcm_errors_total{code}`, `alerts_tokens_removed_total`, `alerts_tokens_purged_total` (tokens not registered for 60 days), `alerts_duplicates_total`, `alerts_expired_total` (alerts too old to push), `alerts_no_recipients_total`, `alerts_invalid_total`, `alerts_bad_signature_total` and `alerts_signatures_checked` (see [Stored telemetry and alerts](#stored-telemetry-and-alerts)), `alerts_dispatch_delay_seconds` (`detected_at` to `dispatched_at`), `alerts_consumer_lag`, `alerts_kafka_group_errors_total` (consumer group sessions lost or refused, #14), `alerts_commit_errors_total` (failed offset commits, each retried within a second until it succeeds), `alerts_dry_run` and `alerts_step_errors_total{step}` (`dedupe check`, `recipients lookup`, `token removal`, `mark dispatched`, `token purge`), and `alerts_hops_unrecorded_total`.
- **Not yet:** the app can't fetch an alert's details by `alert_id` until the API serves alerts (#39).

### Checking delivery on a phone

A manual check that an alert reaches the app as a notification (#54), on the Android emulator. Last done 2026-12-06 on Android 16 (API 36).

1. **The key.** Set `FCM_CREDENTIALS_FILE` (above), or `FCM_CREDENTIALS=adc` on a GCP VM, and `make up`. In Prometheus, `alerts_dry_run` must be 0.
2. **The emulator.** Create an AVD from a **Google Play** system image: FCM needs Google Play services, which the plain AOSP images lack. Start it, then run the app from pulsesync-mobile in debug, with Kong at the host's `KONG_PROXY_HOST_PORT` (8000 unless `infra/.env` changes it):

   ```sh
   flutter run -d emulator-5554 --dart-define=API_BASE_URL=http://10.0.2.2:8000
   ```

   `10.0.2.2` is the emulator's address for the host. Only debug builds accept plain http, and only to that address (pulsesync-mobile #30). Never use that build on a physical phone, where the address could be another machine on the network and the ID token would go to it in the clear.
3. **Sign in and follow.** Sign in as a user on the staff list (`make seed-staff`). The app registers its FCM token on sign-in. In the app, follow a simulated ward, say `sim-ward-01`, which holds `sim-dev-00001`, `sim-dev-00005`, `sim-dev-00009` and so on (see [Simulated devices](#simulated-devices)).
4. **Stream and inject.** Start the simulator against Kong (pulsesync-sim-bench's README), then inject a critical frame for a device in that ward, with the app open:

   ```sh
   PULSESYNC_API_KEY=<SIM_FLEET_API_KEY> .venv/bin/pulsesync-sim --url http://localhost:8000/v1/telemetry
   curl -XPOST localhost:8090/inject -H 'Content-Type: application/json' -d '{"devices": ["sim-dev-00001"]}'
   ```

   Expect a notification within a second or two, `alert dispatched` with the alert's ID in `docker compose -f infra/docker-compose.yml logs alerts`, and `alerts_pushes_total{result="sent"}` up by one per token. `make alert-timeline ALERT_ID=<id>` shows the five hops and a `received_at` row with `delivery` `foreground`.
5. **Background.** Clear the notification, press Home, and inject for another patient in the ward. The same patient again within `WORKERS_ALERT_CLEAR_AFTER` (60 s) of its last critical frame is suppressed as a repeat. The receipt's `delivery` should be `background`.
6. **Once only.** Restart the alert service (`docker compose -f infra/docker-compose.yml restart alerts`): nothing is pushed again. Then stop it, move its group back a few minutes, and start it again, so Kafka delivers the alerts a second time:

   ```sh
   docker compose -f infra/docker-compose.yml stop alerts
   docker compose -f infra/docker-compose.yml exec kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:9095,kafka-2:9095,kafka-3:9095 \
     --command-config /etc/kafka/pulsesync/admin.properties \
     --group alerts --topic alerts --reset-offsets --to-datetime <UTC time a few minutes ago, e.g. 2026-12-06T00:14:00.000> --execute
   docker compose -f infra/docker-compose.yml start alerts
   ```

   `alerts_duplicates_total` goes up by the number of alerts replayed and no notification arrives. Keep the rewind within the last 6 minutes, or the older alerts are dropped as expired (`alerts_expired_total`) before the duplicate check is reached.

Things seen on the last run:
- **Old tokens are cleaned up.** Tokens from earlier installs of the app on the same emulator come back `UNREGISTERED` on the first push, are deleted and counted as `token_invalid`; that's expected.
- **A second notification may be silent.** With an alert notification still in the shade, Android 16 grouped the next one with it under a summary of its own and showed it without sound or a pop-up. Clear the shade between checks.
- **The emulator's clock is off.** It ran 0.5–1.3 s behind the host, so `received_at` came before `sent_at` and the receipt was counted in `api_alert_hop_negative_total`. Latency figures from the emulator aren't usable; Experiment 1 needs a phone (see [Clock synchronisation](#clock-synchronisation)).

## Alert latency

Experiment 1 asks where the time goes between the simulator sending a critical frame and the alert reaching a phone (#11). Each alert carries a timestamp per hop (`pulsesync.v1.HopTimestamps`), each hop has a Prometheus histogram, and one alert's timeline can be read back from the database.

| # | Hop | From → to | Set by | Histogram | Clocks |
| --- | --- | --- | --- | --- | --- |
| 1 | Network and Kong | `sent_at` → `ingested_at` | simulator, ingest | `ingest_transit_delay_seconds` (per frame) | simulator's → server's |
| 2 | Kafka | `ingested_at` → `consumed_at` | ingest, workers | `workers_consume_delay_seconds` (per frame) | server's |
| 3 | Rules | `consumed_at` → `detected_at` | workers | `workers_detect_delay_seconds` (per alert) | server's |
| 4 | Alerts topic and dispatch | `detected_at` → `dispatched_at` | workers, alert service | `alerts_dispatch_delay_seconds` (per alert) | server's |
| 5 | FCM and the phone | `dispatched_at` → `received_at` | alert service, app | `api_alert_receive_delay_seconds{delivery}` (per receipt) | server's → phone's |
| | End to end | `sent_at` → `received_at` | | `api_alert_end_to_end_seconds{delivery}` (per receipt) | simulator's → phone's |

- **Dashboard.** "PulseSync alert latency" in Grafana shows p50, p95 and p99 for each hop and end to end, hop 5 by `delivery`, and how many alerts and receipts the range holds. Its rate window (5 m by default) is a dashboard variable: widen it for sparse alerts.
- **One alert's timeline.** `make alert-timeline ALERT_ID=<alert_id>` (without `ALERT_ID`, the latest dispatched alert) prints each hop's time, the time since the previous hop and since `sent_at`, and a `received_at` row for each phone that reported the alert:

  ```text
        hop      | user_id | delivery |              at               | since_previous_ms | since_sent_ms
  ---------------+---------+----------+-------------------------------+-------------------+---------------
   sent_at       |         |          | 2026-11-18 01:22:41.32592+00  |                   |           0.0
   ingested_at   |         |          | 2026-11-18 01:22:41.327314+00 |               1.4 |           1.4
   consumed_at   |         |          | 2026-11-18 01:22:41.33489+00  |               7.6 |           9.0
   detected_at   |         |          | 2026-11-18 01:22:41.335356+00 |               0.5 |           9.4
   dispatched_at |         |          | 2026-11-18 01:22:41.36304+00  |              27.7 |          37.1
   received_at   | <uid>   | background | …                           |                 … |             …
  ```

  The backend's hops are in `alert_hops`, written by the alert service before it pushes, and `received_at` in `alert_receipts` (see the API's alert receipts). `alert_hops` holds timestamps only, no patient or reading. The script exits non-zero if the alert isn't there.
- **Populations differ.** Hops 1 and 2 count every frame, hops 3 and 4 every alert, and hop 5 and end to end every receipt, so a hop's quantiles aren't those of the alerts alone. For Experiment 1's numbers per alert, use the timelines.
- **Backlogs show up.** An alert the alert service picks up late (it was stopped) has a long hop 4, which lands in the histogram's top bucket; alerts over 6 min old aren't pushed at all (`alerts_expired_total`). Clear or skip those before a run.
- **Hop 5 starts before the hops are stored.** `dispatched_at` is taken just before the alert service writes `alert_hops`, so hop 5 includes that write: a few milliseconds, and at most its 5 s timeout while the database struggles.
- **Dispatched again.** An alert the alert service dispatches a second time (it stopped before marking the first, or its 24 h dedupe mark expired) keeps the first `dispatched_at` once that attempt pushed, so each phone's receipt is measured from the push that reached it first. It takes the new one only if the earlier attempt stopped before pushing. If the service is killed in the middle of its pushes, before noting them in `alert_hops`, the next attempt takes over the row, and a phone that got the first push then shows a short or negative hop 5.
- **Receipts come from the app.** Any staff member can report a receipt for an alert ID they know, with any `received_at` in the accepted window, and the first per user and alert counts. For Experiment 1's figures, use the timelines of the test accounts' phones, not the histograms alone.
- **Negative hops.** Hops 1 and 5, and end to end, compare two machines' clocks. When one comes out negative it's clock skew, not latency: it's left out of the histogram and counted in `ingest_transit_negative_total` or `api_alert_hop_negative_total{hop}` (`receive`, `end_to_end`), shown on the dashboard. Any count there almost always means a clock is off (the rare exception is the kill in the middle of pushes above).

### Clock synchronisation

Hops 2 to 4 are measured on one clock when the stack runs on one host: every container reads the host kernel's clock. Hops 1 and 5, and end to end, cross machines, so each includes the offset between two clocks. An offset of 20 ms is an error of 20 ms in those hops, and a large one shows up as negative hops. Before each Experiment 1 run:

1. **The simulator's host and the servers** keep time with NTP. On Linux, `timedatectl status` should say `System clock synchronized: yes`, and `chronyc tracking` (if chrony is the client) shows the current offset, which should be a few milliseconds at most. In a cloud deployment (#15), each VM must sync too: Compute Engine's images sync with `metadata.google.internal` by default.
2. **WSL 2 and Docker Desktop** can fall behind after the PC sleeps or hibernates. Compare `date -u +%T.%N` in WSL with `docker run --rm busybox date -u` and with an NTP reference. If they've drifted, run `sudo hwclock -s` in WSL, or `wsl --shutdown` and start Docker Desktop again. With the simulator on the same PC, hop 1's p50 of a millisecond or two (as above) also bounds the offset between the simulator and the stack.
3. **The test phone** uses automatic network time (Settings → System → Date & time → Set time automatically). Android doesn't report its offset, which is often tens of milliseconds and can be more. Before and after a run, measure it with an NTP client app against the same servers as the hosts, and record it with the results, so hop 5 and end to end can be corrected or given an error bar.

Record each offset with the run's results.

## Monitoring alerts

Prometheus evaluates the alert rules in `prometheus/rules/pulsesync.yml` (#110) and sends firing ones to Alertmanager, which posts them to a Discord channel, grouped by alert and job, again while they last (critical ones every hour, warnings every 4 hours), and once more when they resolve. While a service has no instance up, its `TargetDown` is held back under `ServiceDown`.

- **Where they go.** Create a webhook in the channel (Server Settings → Integrations → Webhooks → New Webhook → Copy Webhook URL), set `ALERTMANAGER_DISCORD_WEBHOOK_URL` in `infra/.env` to it, and `make up`. The URL is a secret: anyone who has it can post to the channel. It must be a Discord webhook URL, `https://discord.com/api/webhooks/<id>/<token>` (also `ptb.`, `canary.` or `discordapp.com`, an `/api/v<n>/` path, and `?thread_id=` for a forum channel), or Alertmanager won't start. Without it, alerts show only in Grafana, where you have to look for them.
- **Dead man's switch.** If Prometheus or Alertmanager stops, or Discord stops taking the messages, no alert can say so. So the rules include `Watchdog`, which always fires, and Alertmanager sends it about every 2 minutes to `ALERTMANAGER_WATCHDOG_URL`, an outside service that raises the alarm when it stops hearing from it. With [healthchecks.io](https://healthchecks.io), which has a free plan: add a check with a period of 5 minutes and a grace time of 5 minutes, add an integration that reaches you (email, or the Discord one, in a channel other than the alerts'), and set `ALERTMANAGER_WATCHDOG_URL` to its ping URL (`https://hc-ping.com/<uuid>`). The ping carries only the `Watchdog` alert. When Alertmanager's messages to Discord fail (`AlertDeliveryFailing`, which can't reach Discord itself), it holds back the pings, so the switch alarms then too. Without the URL, nothing notices alerting going quiet; set both before a shared deployment (#15).
- **From files.** To read either URL from a file instead (a compose secret, as in a shared deployment), set `ALERTMANAGER_DISCORD_WEBHOOK_URL_FILE` or `ALERTMANAGER_WATCHDOG_URL_FILE` on the `alertmanager` service in a compose override, and leave the variable empty. Alertmanager runs as `nobody` (uid 65534), and outside Swarm a compose secret keeps its host file's owner and mode, so the file must be readable by that uid (`sudo chown 65534 file && chmod 400 file`), or Alertmanager won't start.
- **Seeing and silencing alerts.** In Grafana, under Alerting, choose the Alertmanager data source: Active notifications lists the alerts, and Silences mutes one while you fix its cause. The stack overview dashboard's "Firing alerts" panel lists them too. Alertmanager's own port isn't published, because its API has no authentication and accepts any `Host` header, so a web page could use DNS rebinding to silence alerts or post fake ones to the channel; from a shell, use `docker compose -f infra/docker-compose.yml exec alertmanager amtool --alertmanager.url=http://localhost:9093 alert` (or `silence`). Containers on the compose network can still reach the API.
- **Dashboard.** The stack overview dashboard shows the caught-up lag (with the 15 s line), fallbacks and errors per minute, and the alerts now firing.
- **Tests.** `make monitoring-check` checks Prometheus's config and rules with `promtool`, runs each rule's tests in `prometheus/tests/pulsesync.test.yml` (each alert fires on its series and not before its time), checks Alertmanager's config with `amtool`, and that `Watchdog` goes to the dead man's switch and the rest to Discord. CI runs it. After `make up`, pausing Redis (`docker compose -f infra/docker-compose.yml pause redis`) while telemetry flows fires `HeartbeatDetectionHeldBack`, `HeartbeatLagFallback` and `HeartbeatSweepErrors` within about 2 minutes; `unpause` to recover. With no telemetry flowing, the workers count as caught up even while stuck.
- **During `make up`.** Prometheus starts before the services, so `ServiceDown` can fire for a service that's still building, and resolves once it's up.

| Alert | Severity | Fires when | What to do |
| --- | --- | --- | --- |
| `Watchdog` | none | Always, while Prometheus and Alertmanager work. Sent to the dead man's switch only. | Nothing. If the switch alarms, check that Prometheus and Alertmanager are up, and `AlertDeliveryFailing`. |
| `AlertDeliveryFailing` | critical | Discord refused or failed one of Alertmanager's messages in the last 15 minutes (a deleted webhook, an outage). It holds back the Watchdog, so the dead man's switch alarms. | Alertmanager's logs (`docker compose -f infra/docker-compose.yml logs alertmanager`); a new webhook if the old one was deleted. |
| `ServiceDown` | critical | No instance of Kong, ingest, persist, workers, api or alerts has been scraped for 1 minute (it's stopped, crashed or failing its scrapes). With no workers, the heartbeat alerts below go quiet too; with no Kong, no telemetry arrives, so every device is flagged as disconnected. | `docker compose -f infra/docker-compose.yml --profile app ps` and the service's logs; `make up` starts it again. |
| `TargetDown` | warning | One scrape target has failed for 1 minute: Prometheus, Grafana, Alertmanager, or one instance of a service while others are up. | That container's health and logs. |
| `HeartbeatDetectionHeldBack` | critical | The workers' caught-up time has trailed now by over 15 s for a minute: disconnects aren't announced until it catches up, or until `WORKERS_HEARTBEAT_MAX_LAG` passes (see [Heartbeat detection](#heartbeat-detection), **Lag**). | Find why the workers are stuck: their logs, Redis (`workers_redis_errors_total`), `WorkersCommitErrors`, `WorkersBacklogHigh` and a rebalance (a worker restarting). |
| `HeartbeatLagFallback` | warning | The sweep went by `WORKERS_HEARTBEAT_MAX_LAG` before now in the last 5 minutes: disconnects flagged then may be false. | Fix the lag as above. Check disconnect alerts from that time against the devices; those that sent again went `ONLINE`. |
| `HeartbeatCaughtUpCheckFailing` | warning | The workers' Kafka admin requests (listing offsets) have kept failing for 2 minutes, so the caught-up time stands still. | The workers' logs ("couldn't check how far the workers have caught up") and Kafka's health, and the `workers` user's ACLs (see [Kafka security](#kafka-security)). |
| `WorkersCommitErrors` | warning | A batch's offsets failed to commit in the last 5 minutes; until they do, the caught-up time can't pass them. | The workers' logs and Kafka's health. Commits are retried within a second; a lasting failure also holds detection back. |
| `HeartbeatSweepErrors` | warning | A heartbeat sweep or a disconnect publish failed in the last 5 minutes (Redis or Kafka). | The workers' logs, Redis and Kafka. A device not flagged is taken again after 2 s. |
| `WorkersBacklogHigh` | warning | The workers' consumer group has lagged by over 5000 frames for 2 minutes. | More workers (see [Scaling ingest and the API](#scaling-ingest-and-the-api)), or what slows them (Redis). A flood of one device's frames lands on one partition (#83). |
| `WorkersBacklogCheckFailing` | warning | The workers' Kafka admin requests (listing the group's offsets) have kept failing for 2 minutes, so `workers_backlog_records` stands still at its last value and `WorkersBacklogHigh` can't fire. | As for `HeartbeatCaughtUpCheckFailing`. |
| `PersistBacklogHigh` | warning | Persist's telemetry consumer group has lagged by over 5000 frames for 5 minutes: the telemetry history is behind, and frames not stored within the topic's 7-day retention are lost. | Persist's logs: a database outage shows as `persist_insert_errors_total` rising. Otherwise more instances (see [Stored telemetry and alerts](#stored-telemetry-and-alerts), **Scaling**). |
| `PersistAlertBacklogHigh` | warning | Persist's alerts consumer group has lagged by over 100 alerts for 5 minutes: `GET /v1/patients/{id}/alerts` is missing recent alerts, which are lost if not stored within the topic's 7-day retention. | As for `PersistBacklogHigh`, with `persist_alert_insert_errors_total`. Alerts still reach phones and the live feed; only the history is behind. |
| `PersistBacklogCheckFailing`, `PersistAlertBacklogCheckFailing` | warning | Persist's Kafka admin requests (listing the group's offsets) have kept failing for 2 minutes, so its backlog gauge stands still at its last value and the backlog alert above can't fire. | Persist's logs and Kafka's health, and the `persist` user's ACLs (see [Kafka security](#kafka-security)). |
| `IngestRegistryRefreshFailing` | warning | Ingest failed to reload the device registry in the last 5 minutes (the database is down or unreachable). It keeps its last copy for up to `INGEST_REGISTRY_MAX_AGE`, then fails closed. | The database's health and ingest's logs ("device registry refresh failed"). |
| `IngestRegistryStale` | critical | Ingest rejected frames in the last 5 minutes because its registry is older than `INGEST_REGISTRY_MAX_AGE`: telemetry isn't getting through, and devices will be flagged as disconnected. | Bring the database back; ingest accepts frames again at its next successful reload (within `INGEST_REGISTRY_REFRESH`). |
| `PersistInsertErrors` | warning | Persist's inserts failed in the last 5 minutes and are being retried; after `PERSIST_UNHEALTHY_AFTER` its `/healthz` fails too. | The database's health and persist's logs ("insert failed; retrying"). |
| `WorkersThresholdsRefreshFailing` | warning | The workers failed to reload the thresholds, or to listen for changes to them, in the last 5 minutes. They keep their last rules, or a worker started during the outage uses the copy cached in Redis, so edits since aren't applied. | The database's health and the workers' logs ("thresholds refresh failed", "starting from the copy cached in Redis"). |
| `WorkersRedisErrors` | warning | A Redis step of the workers' batches failed in the last 5 minutes; batches are retried, so windows and threshold alerts wait meanwhile. | Redis's health and the workers' logs. |
| `WorkersRedisRejecting` | critical | Redis replied `OOM` (used memory over `maxmemory`) or `WRONGTYPE` (a key of the wrong type) to the workers in the last 5 minutes (`workers_redis_rejected_total`). Retrying won't get past it: the workers' batches stall (windows and new alerts), or open alerts stop clearing (the closer), until Redis is fixed. | For `oom`, free memory or raise `maxmemory`. For `wrongtype`, find the key of the wrong type and delete it; the error doesn't name it. `window:*` keys and `alert-conditions` are sorted sets, and `alert:{…}` condition keys are strings; the workers' logs say which step failed. |
| `KafkaGroupErrors` | warning | An instance of persist, the workers or the alert service lost its consumer group session (it missed heartbeats for 2 s) or couldn't join, in the last 5 minutes (#14). | Its batch in flight is processed twice; see [Kafka topics](#kafka-topics), **Failover**. Now and then: a network blip or broker pause. Repeated: the broker's load and pauses (GC, disk), or the host's CPU. A service exiting with "kafka refuses the consumer group's 2s session timeout" needs the broker's `group.min.session.timeout.ms` lowered. |
| `AlertsStalled` | critical | Alerts have waited for over a minute with none consumed: caregivers aren't being notified of them (#14). The lag counts the alerts not yet committed, and failed commits are retried. Not caught: with several alert service instances, one stuck while another consumes; and a service that crashes on the same alert at every restart, which counts as consuming it (`ServiceDown` may fire, depending on how long each restart lasts). | The alert service's logs: Redis or the database (`alerts_step_errors_total`, steps retry until they succeed), Kafka commits (`AlertsCommitErrors`). If it isn't running, `ServiceDown` fires instead. |
| `AlertsExpired` | warning | The alert service dropped alerts detected longer ago than `WORKERS_ALERT_RENOTIFY` plus a minute (6 min) in the last 5 minutes, so it didn't push them (#119). Expected once when a new consumer group first starts, as it drops the topic's retained alerts. | Whether the alerts waited (`AlertsStalled` earlier, the service's step errors, FCM errors) or the alert service's clock is ahead of the workers' (check NTP on both hosts). |
| `AlertsCommitErrors` | warning | The alert service failed to commit offsets in the last 5 minutes. Commits are retried; until one succeeds, the lag shows alerts already dispatched, and `AlertsStalled` may fire for them. A commit that can't succeed (the topic was deleted, or the instance dropped from the group) is given up and logged at error; that partition's lag then stays until a later commit on it. | The alert service's logs and Kafka's health; `KafkaGroupErrors` if it also lost its group session. |
| `UnconditionalThresholdEdits` | warning | The API refused a threshold edit without the expected values in the last 15 minutes (#76). | Find the client still sending edits without the expected values (an outdated dashboard, or a script editing thresholds directly) and update it. |
| `AlertPushesRefused` | critical | FCM refused the alert service itself in the last 5 minutes (a revoked key, a missing role, a wrong endpoint): alerts aren't reaching phones. | See [Alert delivery](#alert-delivery), **When FCM refuses the service itself**: the alert service's logs, the key and its role. |
| `IngestBypassAttempts` | warning | Ingest refused a request without the gateway key in the last 5 minutes (#80). | Something on the compose network is sending to ingest directly, or Kong and ingest disagree on `INGEST_GATEWAY_KEY` (after changing it, see [Kong](#kong)). |
| `UnsignedAlerts` | warning | Persist, the API's live feed or the alert service skipped an alert without the workers' signature in the last 5 minutes (#39). | Something other than the workers produced to the `alerts` topic (`make test-integration` does, once), or the services disagree on `LOG_HASH_KEY`: then real alerts aren't being stored, shown or pushed by the one that differs. Compare `LOG_HASH_KEY` across services and restart the one that's wrong (see [Stored telemetry and alerts](#stored-telemetry-and-alerts)). |
| `AlertSignaturesNotChecked` | warning | Persist, the API or the alert service (the `job` label) has had no `LOG_HASH_KEY` for a minute, so it takes alerts from anything that can produce to the topic. | Set `LOG_HASH_KEY` for that service, the same as the workers', and restart it. |

The counters behind the last four, `UnconditionalThresholdEdits`, `IngestRegistryStale` and `WorkersRedisRejecting` are exported at 0 from each service's start, so a first increase after a restart is seen, unless it comes before Prometheus first scrapes the new instance: up to about 20 s after a container is recreated, while compose DNS gives it a new address (Prometheus looks every 15 s). The same goes for the workers' counters: fallbacks in a recreated worker's first seconds, as its first sweeps catch up, can go unseen.

## Simulated devices

Ingest only accepts frames from devices registered in the `devices` table, with the patient they're assigned to. `make up` registers 100 simulated devices matching [pulsesync-sim-bench](https://github.com/HomeslicePorkchop/pulsesync-sim-bench)'s defaults: `sim-dev-00001` is assigned to `sim-pat-00001`, and so on. For more devices, another `--device-prefix`, or another number of wards:

```sh
make seed-sim SIM_DEVICES=10000 SIM_PREFIX=sim SIM_WARDS=10
```

- **Wards.** The patients are spread round-robin over `SIM_WARDS` wards (default 4), named `<prefix>-ward-01`, `<prefix>-ward-02`, and so on: patient N goes to ward ((N − 1) mod `SIM_WARDS`) + 1, so the 100 default patients are 25 per ward. `SIM_WARDS` must be a whole number from 1 to 99, `SIM_DEVICES` from 1 to 100,000, and `SIM_PREFIX` 1 to 32 lower-case letters, digits and hyphens; anything else fails before any change.
- **Safe to re-run.** It only adds devices and patients, and only sets the ward of a patient that has none, so it never moves a patient: not one moved by hand (the API can't change wards), and not on a re-run with a different `SIM_WARDS`. A ward cleared to NULL counts as none, though, and is filled in again on the next run. Patients registered before wards existed get one on the next run that covers them.
- Ingest reloads the registry every 30 s, so new devices are accepted within that time.

## Kafka topics

| Topic | Partitions | Message |
| --- | --- | --- |
| `telemetry` | 12 (`TELEMETRY_PARTITIONS`) | `pulsesync.v1.TelemetryFrame` |
| `alerts` | 12 (`ALERTS_PARTITIONS`) | `pulsesync.v1.Alert` |
| `alert-clears` | 12 (`ALERTS_PARTITIONS`) | `pulsesync.v1.AlertCleared` |
| `device-status` | 12 (`DEVICE_STATUS_PARTITIONS`) | `pulsesync.v1.DeviceStatus` |

A consumer group can use at most one consumer per partition, so each topic supports up to 12 consumers in a group: up to 12 stream workers on `telemetry`, and 12 alert service or persist instances on `alerts` (12 splits evenly across 1, 2, 3, 4, 6 or 12). `alerts` and `alert-clears` share one setting: both are keyed by patient, and the API rebuilds open alerts from the two together. Alert volume is low; the 12 partitions (3 before #143) are there so the alert service can scale past 3 instances, since changing a count later breaks per-key ordering (below).

**Changing a partition count.** `kafka-init` never shrinks or changes an existing topic. Don't use `kafka-topics.sh --alter` to add partitions: records are placed by key, so adding partitions moves most patients and devices to another one, and a consumer can then read a patient's newer alerts before their older ones, or a device's older status after its newer one. Instead, set the count in `infra/.env` and wipe Kafka's data:

```sh
make down
docker volume rm pulsesync_kafka-1-data pulsesync_kafka-2-data pulsesync_kafka-3-data
make up
```

Use your `COMPOSE_PROJECT_NAME` instead of `pulsesync` if you set one. This deletes everything Kafka stores: the topics, the consumer groups' offsets, and the SCRAM users and ACLs. The database, Redis, `infra/.env` and `infra/kafka-tls/` are kept, and `make up` creates the topics and sets the users and ACLs from `init.sh` again. **DENY ACLs added by hand are lost**, so a leaked user blocked that way gets its access back (`init.sh` recreates it with the password in `infra/.env` and its ALLOW ACLs) unless its password was also changed: add them again after `make up` (see **`init.sh` is the whole list** below). Telemetry and alerts not yet consumed are lost, and the API forgets the open alerts until their conditions alert again, within `WORKERS_ALERT_RENOTIFY` (5 min).

**Existing stacks keep 3 partitions until migrated.** `make up` never changes a setting already in `infra/.env`, so one created before #143 still says `ALERTS_PARTITIONS=3` and `DEVICE_STATUS_PARTITIONS=3`, and its topics stay at 3 either way. To move to 12, change both to `12` in `infra/.env` and wipe Kafka's data as above.

## Kafka nodes

Kafka runs as three nodes, `kafka-1`, `kafka-2` and `kafka-3`, each both a broker and a KRaft controller (#137). Every topic has a replica on each node (replication factor 3, the brokers' default and what `kafka-init` creates the services' topics with, as do the integration tests theirs), and `min.insync.replicas` is 2, on the topics and as the brokers' default, so it covers the internal `__consumer_offsets` too. Every producer writes with `acks=all` (franz-go's default, spelled out in ingest), so a write is acknowledged once two nodes have it.

- **One node down.** The controllers need two of the three to agree, and each partition's two remaining replicas are enough for writes, so telemetry is still accepted and alerts still flow. A crashed node is noticed after the brokers' session timeout (9 s); until its partitions get new leaders, ingest may answer `503` for frames on them, and consumers wait. An acknowledged write is on at least two nodes, so it survives losing either one.
- **Two nodes down.** Writes stop (`503` from ingest) until one comes back: one replica is fewer than `min.insync.replicas`, and one controller isn't a quorum. Nothing acknowledged is lost.
- **Coming back.** A restarted node (`docker compose -f infra/docker-compose.yml start kafka-2`) catches up from the others and rejoins every partition's in-sync replicas by itself. Leadership moves back to it within 5 minutes (Kafka's automatic leader rebalancing).
- **Clients** are given all three as seed brokers (`KAFKA_BROKERS`, the services' default), so a service that restarts while one node is down still connects. Compose itself starts `kafka-init` and the services only once all three nodes are healthy, so `make up` waits for a stopped node: start it first.
- **Tested:** `make test-failover` (`internal/kafkafailover`, run in CI after the integration tests) kills each node in turn and waits for its partitions to get new leaders. Then it checks that ingest accepts a frame on every `telemetry` partition, those the node led included, and that a critical frame raises an alert which the alert service consumes (its group commits past it). Finally it restarts the node and waits until no partition of any topic, `__consumer_offsets` included, lacks an in-sync replica. It stops containers, so don't run it while other tests use the stack; it needs the `integration-tests` user, so it can't run where `KAFKA_TESTS_PASSWORD` is empty. CI also checks every topic, `__consumer_offsets` included, has 3 replicas, all in sync, and the services' topics `min.insync.replicas=2`.
- **Moving to three Kafka nodes.** A stack created before #137 kept its data in the volume `pulsesync_kafka-data`, which the nodes don't use: theirs are `pulsesync_kafka-1-data` to `-3-data`, so they start empty and `kafka-init` creates the topics, users and ACLs afresh. What was in the old volume stays there unused: telemetry and alerts not yet consumed, and the consumer groups' offsets. The API forgets the open alerts until their conditions alert again, within `WORKERS_ALERT_RENOTIFY` (5 min), and DENY ACLs added by hand must be added again. The first `make up` also replaces the TLS certificate, which lacks the nodes' names, and stops, asking for `make down` and `make up`. Then remove the old volume (with your `COMPOSE_PROJECT_NAME` instead of `pulsesync` if you set one):

  ```sh
  docker volume rm pulsesync_kafka-data
  ```

  `KAFKA_HOST_PORT` is now `KAFKA_1_HOST_PORT` (and `KAFKA_2_HOST_PORT`, `KAFKA_3_HOST_PORT`); a `KAFKA_HOST_PORT` left in `infra/.env` is ignored.

**Failover (#14).** Persist, the workers and the alert service consume with a 2 s session timeout, a heartbeat every 500 ms, cooperative-sticky assignment and fetches that wait at most 200 ms (`internal/kafkagroup`).

- **A crashed instance's partitions are taken over about 2–2.5 s later**, provided the other instances are between batches. A rebalance waits for every remaining instance to finish the batch it has in hand, up to the rebalance timeout (60 s, 90 s for the alert service), so a crash while the others are retrying through a Redis or database outage, or while the alert service is pushing a long batch, is taken over only once they finish.
- **A stall of over 2 s costs a rebalance.** An instance whose heartbeats stop that long (a network blip, a broker pause) loses its partitions. It still finishes the batch in hand while their new owner processes the same records again, so the windows and the database see them twice (harmlessly) and the alert service may push an alert twice. `KafkaGroupErrors` fires on these.
- **The broker must allow it.** The broker refuses session timeouts below `group.min.session.timeout.ms`, 6 s by default, so compose sets `KAFKA_GROUP_MIN_SESSION_TIMEOUT_MS=2000`. Any other Kafka the services use, the shared deployment's included (#15), needs the same, on every broker and before the services are rolled out: the group coordinator can move to any broker, and on one still at the default every instance of the group would exit at once. A service the broker refuses exits with an error naming the setting, rather than retrying to join with nothing consumed.
- **Tested:** `TestIntegrationKilledMemberTakenOverQuickly` (`internal/kafkagroup`) kills a member with SIGKILL and checks its partitions are consumed again within 3 s.

## Kafka security

Kafka turns away any client without a valid user and password, and each service's user can only use the topics and consumer group it needs (#79). Forged telemetry would otherwise be stored as real vitals, and a forged alert would be pushed to the patient's followers.

- **Listeners**, on each node `kafka-N`. `INTERNAL` (`kafka-N:9092`, for containers) and `EXTERNAL` (`localhost:9094`, `9096` and `9097`, for the host; not 9095, which is `BROKER`'s port in the containers, so no node's EXTERNAL address leads to another listener from inside one) need SASL/SCRAM-SHA-512 over TLS. `BROKER` (`kafka-N:9095`, not published) is for traffic between brokers and the admin tools, and `CONTROLLER` (`kafka-N:9093`, not published) for the controller quorum's, both with SASL/PLAIN over TLS as `admin`. Every listener uses TLS, so the services can run on other hosts (#15), and `admin`'s password never crosses the network between nodes in the clear.
- **Reauthentication.** Clients must log in again every 10 minutes (`KAFKA_CONNECTIONS_MAX_REAUTH_MS`), so a changed password, or a user `kafka-init` removed, ends sessions already logged in within that time (#15). Without it, a logged-in connection lasts until it closes. franz-go and Kafka's own clients reauthenticate without dropping the connection.
- **TLS.** `make up` (`init-env.sh`) creates a CA and the brokers' certificate in `infra/kafka-tls/` (gitignored), with `openssl`: `ca.pem` is the CA that clients trust, and `kafka.pem` holds the certificate and its key, encrypted with `KAFKA_TLS_KEY_PASSWORD`. The three nodes share it, so one node's key could pass for another's; they share `admin`'s password anyway. The CA's key is deleted after signing. The certificate is valid for 825 days for `kafka-1`, `kafka-2` and `kafka-3`, which the nodes reach each other by, and the names in `KAFKA_TLS_SANS` (`localhost` and `127.0.0.1` by default), which are kept in `infra/kafka-tls/sans`. Once it expires within 30 days, or `KAFKA_TLS_SANS` names something else (a name added or removed), `make up` creates new ones and stops, asking you to run `make down` and then `make up`; then give the new `ca.pem` to any client outside the stack. After changing `KAFKA_TLS_KEY_PASSWORD`, delete `infra/kafka-tls/` and run `make up`. After new certificates are created, run `make down` and `make up`, so every container reads the new files.
- **Users.** Each has its own password in `infra/.env`, generated by `make up`. `kafka-init` sets them on every `make up`, so to change one, edit `infra/.env` and run `make up`. Passwords must be letters and digits only.

  | User | Password | May |
  | --- | --- | --- |
  | `ingest` | `KAFKA_INGEST_PASSWORD` | write `telemetry` |
  | `persist` | `KAFKA_PERSIST_PASSWORD` | read `telemetry` in group `persist`, and `alerts` in group `persist-alerts` |
  | `workers` | `KAFKA_WORKERS_PASSWORD` | read `telemetry` in group `workers`; write `alerts`, `alert-clears` and `device-status` |
  | `alerts` | `KAFKA_ALERTS_PASSWORD` | read `alerts` in group `alerts` |
  | `api` | `KAFKA_API_PASSWORD` | read `telemetry`, `alerts`, `alert-clears` and `device-status`, without a group |
  | `kafka-ui` | `KAFKA_UI_PASSWORD` | read and describe the four topics above, describe groups `persist`, `persist-alerts`, `workers` and `alerts` and the cluster; not `__consumer_offsets` or any topic added later |
  | `integration-tests` | `KAFKA_TESTS_PASSWORD` | read and write the four topics above; create, delete, read and write topics named `it-*`; join and delete groups named `it-*`; describe groups `workers` and `alerts`. Only exists where `KAFKA_TESTS_PASSWORD` isn't empty |
  | `bench` | `KAFKA_BENCH_PASSWORD` | read `alerts`, without a group, for pulsesync-sim-bench's alert recorder. Only exists where `KAFKA_BENCH_PASSWORD` isn't empty |
  | `admin` | `KAFKA_ADMIN_PASSWORD` | anything (super user), but only on `BROKER` and `CONTROLLER` (PLAIN): `kafka-init`, the healthcheck and the nodes themselves. It has no SCRAM password, so it can't log in on `INTERNAL` or `EXTERNAL` |

  The ACLs are in [`kafka/init.sh`](kafka/init.sh). A service given another group (`PERSIST_GROUP`, `WORKERS_GROUP`, `ALERTS_GROUP`) can't join it without a matching ACL.
- **`init.sh` is the whole list (#103).** On every `make up`, `kafka-init` adds what `init.sh` lists, then removes every SCRAM user and every ALLOW ACL on the broker that it doesn't list, printing each one (`Removed Kafka user …`, `Removed Kafka ACL: …`). DENY ACLs added by hand are kept (`Kept Kafka ACL: …`), since they only take access away, e.g. to block a leaked user at once. So to retire a user or take away an ACL, delete it from `init.sh` and run `make up`. Anything added by hand with `kafka-configs.sh` or `kafka-acls.sh` is removed the same way: add it to `init.sh` instead. If the broker's listing doesn't show everything `init.sh` just set, `kafka-init` stops before removing anything; if it finds an ACL it can't remove, it removes the rest and then fails.
- **Passwords from files.** Instead of the variables in `infra/.env`, each password can come from a file, such as a Docker secret or one written from a secret manager, so it isn't in the container's environment (`docker inspect`, `/proc/<pid>/environ`). `make up` keeps using the variables. A file holds only the password; the services and `kafka-init` ignore a trailing newline, the broker doesn't, so write it with `printf '%s'`.
  - **Services:** `KAFKA_SASL_PASSWORD_FILE`, with `KAFKA_SASL_PASSWORD` set to empty (compose sets it; setting both is an error).
  - **`kafka-init`:** `<NAME>_FILE` for each password `<NAME>` it reads, with `<NAME>` set to empty, e.g. `KAFKA_INGEST_PASSWORD_FILE`, and `PULSESYNC_ADMIN_PASSWORD_FILE` for admin's. A password that isn't letters and digits only is refused.
  - **The broker:** Kafka's own config provider reads admin's password from a file named after it in a directory. Set `KAFKA_CONFIG_PROVIDERS: dir` and `KAFKA_CONFIG_PROVIDERS_DIR_CLASS: org.apache.kafka.common.config.provider.DirectoryConfigProvider`, and in both `KAFKA_LISTENER_NAME_BROKER_PLAIN_SASL_JAAS_CONFIG` and `KAFKA_LISTENER_NAME_CONTROLLER_PLAIN_SASL_JAAS_CONFIG` replace both passwords with `$${dir:/run/secrets:kafka_admin_password}` (`$$` keeps compose from reading it as a variable). `KAFKA_SSL_KEY_PASSWORD` can be read the same way. For the healthcheck, set `PULSESYNC_ADMIN_PASSWORD_FILE: /run/secrets/kafka_admin_password` and `PULSESYNC_ADMIN_PASSWORD` to empty.

  `docker-compose.yml` passes the variables, so switch with an override file that mounts the secrets and blanks the variables, e.g. `docker compose -f infra/docker-compose.yml -f secrets.yml up`, with in `secrets.yml` (`kafka-1` and ingest shown; `kafka-2` and `kafka-3` need the same as `kafka-1`, and the other services and their `kafka-init` settings follow the same pattern):

  ```yaml
  secrets:
    kafka_admin_password: {file: /srv/pulsesync/secrets/kafka_admin_password}
    kafka_ingest_password: {file: /srv/pulsesync/secrets/kafka_ingest_password}
  services:
    kafka-1:
      secrets: [kafka_admin_password]
      environment:
        KAFKA_CONFIG_PROVIDERS: dir
        KAFKA_CONFIG_PROVIDERS_DIR_CLASS: org.apache.kafka.common.config.provider.DirectoryConfigProvider
        KAFKA_LISTENER_NAME_BROKER_PLAIN_SASL_JAAS_CONFIG: org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="$${dir:/run/secrets:kafka_admin_password}" user_admin="$${dir:/run/secrets:kafka_admin_password}";
        KAFKA_LISTENER_NAME_CONTROLLER_PLAIN_SASL_JAAS_CONFIG: org.apache.kafka.common.security.plain.PlainLoginModule required username="admin" password="$${dir:/run/secrets:kafka_admin_password}" user_admin="$${dir:/run/secrets:kafka_admin_password}";
        PULSESYNC_ADMIN_PASSWORD: ""
        PULSESYNC_ADMIN_PASSWORD_FILE: /run/secrets/kafka_admin_password
    kafka-init:
      secrets: [kafka_admin_password, kafka_ingest_password]
      environment:
        PULSESYNC_ADMIN_PASSWORD: ""
        PULSESYNC_ADMIN_PASSWORD_FILE: /run/secrets/kafka_admin_password
        KAFKA_INGEST_PASSWORD: ""
        KAFKA_INGEST_PASSWORD_FILE: /run/secrets/kafka_ingest_password
    ingest:
      secrets: [kafka_ingest_password]
      environment:
        KAFKA_SASL_PASSWORD: ""
        KAFKA_SASL_PASSWORD_FILE: /run/secrets/kafka_ingest_password
  ```

  Compose still checks the base file's required variables (`${KAFKA_ADMIN_PASSWORD:?}` etc.) even where the override replaces their values, so set each to a placeholder such as `unused` instead of the password; every container that would get it must then be overridden as above. A `file:` secret keeps the file's own owner and mode, so give it to the user of the containers that read it, mode `0400` or `0440` with a group, never world-readable: uid 65532 (`nonroot`) for the services, the Kafka image's user (`docker compose exec kafka-1 id -u`) for the brokers and `kafka-init`. A secret can also come from a variable (`{environment: KAFKA_ADMIN_PASSWORD}`), which keeps it out of the containers' environment but not out of the host's.
- **TLS is required of every client.** The services won't start without `KAFKA_TLS_CA_FILE`, so they never fall back to trusting any public CA for the broker's name (#103).
- **Running a service on the host**, e.g. `go run ./cmd/persist`, set `KAFKA_BROKERS=localhost:9094,localhost:9096,localhost:9097`, `KAFKA_TLS_CA_FILE=infra/kafka-tls/ca.pem`, `KAFKA_SASL_USERNAME=persist` and `KAFKA_SASL_PASSWORD` to `KAFKA_PERSIST_PASSWORD` from `infra/.env`.
- **Integration tests** connect as `integration-tests`, which may write to the real topics, and they write test data there. Only run `make test-integration` against a local stack, never a shared one, and leave `KAFKA_TESTS_PASSWORD` empty in a shared deployment's settings, so the user isn't created there (an existing one is removed).
- **Benchmarks** (pulsesync-sim-bench) record alerts from the host as `bench`, on `EXTERNAL`, with `KAFKA_BENCH_PASSWORD` from `infra/.env` and the CA `infra/kafka-tls/ca.pem`. The user is opt-in: `make up` doesn't generate its password, so set `KAFKA_BENCH_PASSWORD` to a random value of letters and digits (e.g. `openssl rand -hex 16`) and run `make up` only where benchmarks run. The integration tests skip their `bench` checks while it's empty.
- **Admin tools.** Kafka's command-line tools in any node's container (e.g. `kafka-1`) connect as `admin` with `--bootstrap-server kafka-1:9095,kafka-2:9095,kafka-3:9095 --command-config /etc/kafka/pulsesync/admin.properties`, e.g. `kafka-acls.sh ... --list`.

## Database migrations

Migrations live in `../migrations` as numbered [golang-migrate](https://github.com/golang-migrate/migrate) files (`NNNNNN_name.up.sql` / `.down.sql`). Add a new pair for every schema change, never edit an applied one. `make up` applies anything new.

**Migration `000006` (ward thresholds, #46) needs the new `api` and `workers` running with it.** The old API's threshold edits fail against the new unique key, and old workers would read ward rows as global defaults, so apply it and restart both together (`make up` does: it migrates, then rebuilds and restarts the services). Its down migration refuses to run while `threshold_changes` holds ward audit rows; archive and delete those first.

## Cloud images

The GCP deployment (#15) doesn't build the service images on its VMs. They're built once on your machine and pushed to an Artifact Registry Docker repository in `pulsesync-48c25`, and the VMs pull them from there (#156). You need `gcloud` logged in (`gcloud auth login`) as an account that can manage the project, plus Docker and Go. Every command names the project explicitly, so your gcloud default project doesn't matter. The settings are `make` variables, changed only on the command line (`make cloud-push GCP_REGION=...`), never by a variable of the same name in your environment: `GCP_PROJECT` (default `pulsesync-48c25`), `GCP_REGION` (`us-east1`; keep it the VMs' region, so pulls stay in-region), `GCP_REPOSITORY` (`pulsesync`) and `GCP_VM_SERVICE_ACCOUNT` (`pulsesync-alerts@pulsesync-48c25.iam.gserviceaccount.com`, the account the app VMs run as; see [Alert delivery](#alert-delivery)). The examples below use the defaults.

**Creating the repository**, once per project:

```sh
make cloud-registry
```

This enables the Artifact Registry API, creates the repository with immutable tags, and grants the VMs' service account `roles/artifactregistry.reader` on that repository only (not the project). It's safe to re-run: only what's missing is created. It stops if the service account doesn't exist, or if an existing repository allows tags to be moved.

**Pushing the images:**

```sh
make cloud-push
```

It refuses to run if the worktree has any uncommitted or untracked changes, if the commit isn't on a branch of `origin` (push it first, so others can see the source of what runs), or if your Go isn't the version the Dockerfiles build with (govulncheck checks the standard library of the Go that runs it). It then runs `make vulncheck`, and stops if that fails or if HEAD moved meanwhile. The five images are built for `linux/amd64` from `git archive` of the commit, so nothing uncommitted or gitignored, like `infra/.env`, can reach them. Each is tagged with the full commit hash. They're built in a BuildKit builder created for the run (in a `moby/buildkit` container, pinned by digest in `infra/cloud/push.sh`) and removed after it, so no cache mount is shared with other builds on your machine. Only after all five have built are they pushed, straight from that builder. Tags are immutable: once `<service>:<commit>` is pushed, it can't be moved or deleted, so running it again for the same commit skips the images already pushed, and finishes a push that failed partway. That makes the tag trustworthy only as far as the people who can write to the repository (the project's owners and editors): one of them could push something else under a commit's tag first. The push authenticates through gcloud's Docker credential helper (`docker-credential-gcloud`, installed with gcloud) in a temporary Docker config: your `~/.docker/config.json` isn't used or changed, and no token is saved. It needs a local Docker engine (the current context's, or `DOCKER_HOST`). At the end it prints the settings that run those images.

**Choosing the images the stack runs.** Three settings in `infra/.env` name the images compose runs. Left empty (the default), they're `localhost/<COMPOSE_PROJECT_NAME>/<service>:dev`, built by `make up` and never pulled, as before. To run pushed images, as the cloud VMs do:

```sh
PULSESYNC_IMAGE_REPO=us-east1-docker.pkg.dev/pulsesync-48c25/pulsesync
PULSESYNC_IMAGE_TAG=<commit>   # the full hash cloud-push printed (git rev-parse HEAD)
PULSESYNC_PULL_POLICY=always
```

Then start the services without building: `make up UP_BUILD="--no-build"`. Once the repository, the tag or a policy other than `never` is set, `make up` refuses unless all three are set as above (a regional Artifact Registry repository, a full commit hash, and `always` or `missing`, not `never`) and `UP_BUILD` is `--no-build` (or `--no-build --pull always`; a `--pull` that doesn't pull is refused). Building would put the worktree's images under the registry's name, where `never` or `missing` would then run them instead of the pushed ones. A repository without a registry host would be looked up on Docker Hub. Prefer `always`: as a tag never moves, it only re-checks the manifest at each `make up`, and replaces any local image that has the tag but isn't the pushed one; `missing` skips that check. To deploy another commit, push it and change `PULSESYNC_IMAGE_TAG`.

**Pulling on a VM.** A VM pulls with its attached service account, with no key and no `docker login`: run `gcloud auth configure-docker us-east1-docker.pkg.dev --quiet` once on the VM (your `GCP_REGION`'s host if you changed it), so Docker uses gcloud's credential helper, which gets short-lived tokens for the VM's account from the metadata server. The VM must run as `GCP_VM_SERVICE_ACCOUNT` with `--scopes=cloud-platform` (#146 needs that too). The role is granted on this repository only, so an account without it can't pull, unless it gets read access some other way: a role on the project, folder or organization that includes Artifact Registry reads, such as the basic Viewer or Editor role. The Compute Engine default account usually has Editor, which is one more reason the VMs must not run as it.

Old images aren't cleaned up: with immutable tags, tagged images can't be deleted. Each image is about 30 MB before compression and they share their base layer, so storage stays small, but it's billed beyond Artifact Registry's [free tier](https://cloud.google.com/artifact-registry/pricing).

## Wiping all data

```sh
docker compose -p pulsesync down --volumes
```

Use your `COMPOSE_PROJECT_NAME` instead of `pulsesync` if you set one. This deletes the Kafka, Redis, TimescaleDB, Prometheus and Grafana volumes. `infra/.env` and `infra/kafka-tls/` are kept, so the credentials and certificates stay the same; the next `make up` sets the Kafka users again.

**If you delete `infra/.env`, wipe the volumes too.** The volumes remember the passwords and Kafka cluster ID they were created with, so after `make up` generates new ones, Kafka exits with `Invalid cluster.id` and `migrate` fails with `password authentication failed`.
