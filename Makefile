# Keep in sync with the docker job's matrix in .github/workflows/ci.yml.
SERVICES := ingest persist workers alerts api
BIN_DIR  := bin
COMPOSE  := docker compose -f infra/docker-compose.yml

GOTESTFLAGS ?= -race

# How make up gets the service images: built here by default. CI passes
# "--no-build --pull never" to run the images its docker job built.
UP_BUILD ?= --build

# Simulated devices registered by seed-sim (see infra/seed-sim.sql).
SIM_DEVICES ?= 100
SIM_PREFIX  ?= sim
SIM_WARDS   ?= 4

# The API user added by seed-staff (see infra/seed-staff.sql).
STAFF_ROLE ?= clinician

# Where test-integration finds the stack started by `make up`. Telemetry and
# the API go through Kong; the fleet's API key is read from infra/.env by the
# tests. The services' metrics are read through Prometheus, as no port is
# published. Each host port follows its *_HOST_PORT as compose's does (#66):
# if set in the environment or on the command line, that value, or compose's
# default if it's empty; otherwise the last line setting it in infra/.env,
# read as compose reads it (`export`, `=` or `:`, spaces, quotes and a
# trailing comment), or compose's default if that's empty or not a plain
# number (`${VAR}` isn't expanded). The *_HOST_PORT variables themselves are
# left as given, so `make up` passes compose the same ones.
# env_setting reads $(1) that way, with default $(2); if $(3) is given, a
# value from infra/.env must match it.
env_setting = $(if $(filter undefined,$(origin $(1))),$(or $(shell sed -nE "s/^[[:space:]]*(export[[:space:]]+)?$(1)[[:space:]]*[=:][[:space:]]*//p" infra/.env 2>/dev/null | tail -n 1 | sed -E "s/^\"([^\"]*)\".*/\1/;t;s/^'([^']*)'.*/\1/;t;s/ \#.*//;s/[[:space:]]+$$//"$(if $(3), | grep -xE '$(3)')),$(2)),$(or $($(1)),$(2)))
host_port = $(call env_setting,$(1),$(2),[0-9]+)
kong_port       := $(call host_port,KONG_PROXY_HOST_PORT,8000)
prometheus_port := $(call host_port,PROMETHEUS_HOST_PORT,9090)
redis_port      := $(call host_port,REDIS_HOST_PORT,6379)
redis_replica_port := $(call host_port,REDIS_REPLICA_HOST_PORT,6380)
kafka_1_port    := $(call host_port,KAFKA_1_HOST_PORT,9094)
kafka_2_port    := $(call host_port,KAFKA_2_HOST_PORT,9096)
kafka_3_port    := $(call host_port,KAFKA_3_HOST_PORT,9097)
INGEST_TEST_URL         ?= http://127.0.0.1:$(kong_port)
TEST_PROMETHEUS_URL     ?= http://127.0.0.1:$(prometheus_port)
# Both Redis servers: the tests use whichever is the primary (#139).
WORKERS_TEST_REDIS_ADDR ?= 127.0.0.1:$(redis_port),127.0.0.1:$(redis_replica_port)
# The CA of the Redis servers' TLS certificate, created by `make up`. The
# tests connect as the user pulsesync, with REDIS_PASSWORD from infra/.env.
REDIS_TEST_CA_FILE      ?= $(CURDIR)/infra/redis-tls/ca.pem
KAFKA_TEST_BROKERS      ?= 127.0.0.1:$(kafka_1_port),127.0.0.1:$(kafka_2_port),127.0.0.1:$(kafka_3_port)
# The CA of Kafka's TLS certificate, created by `make up`. The tests connect
# as the user integration-tests, with KAFKA_TESTS_PASSWORD from infra/.env
# (#79, #103).
KAFKA_TEST_CA_FILE      ?= $(CURDIR)/infra/kafka-tls/ca.pem
API_TEST_URL            ?= http://127.0.0.1:$(kong_port)

# The compose project that `make up` starts, for `make down` and `make docker`
# (#133): COMPOSE_PROJECT_NAME, found as the host ports are, otherwise the
# compose file's `name: pulsesync`. up, down and docker refuse a name that
# compose or docker wouldn't take as written (including `${VAR}`), rather
# than acting on a project other than the one compose resolves. The name
# reaches the shell through the environment, so a name read from infra/.env
# is never run (one given in the environment or on the command line is
# expanded by make, as any make variable is). PROJECT_NAME is set with
# override, so a PROJECT_NAME given to make can't replace it.
project_name := $(call env_setting,COMPOSE_PROJECT_NAME,pulsesync)
check_project_name = @case "$$PROJECT_NAME" in ""|[-_]*|*[-_]|*[!a-z0-9_-]*) \
	echo "COMPOSE_PROJECT_NAME \"$$PROJECT_NAME\" is invalid: use lowercase letters, digits, - and _, starting and ending with a letter or digit (see infra/README.md)" >&2; exit 2;; esac

# Git ref that proto-breaking compares the schemas against.
BREAKING_AGAINST ?= main

# The images monitoring-check runs promtool and amtool from: compose's pinned ones.
PROMETHEUS_IMAGE   := $(shell sed -n 's/^ *image: *\(prom\/prometheus:.*\)$$/\1/p' infra/docker-compose.yml)
ALERTMANAGER_IMAGE := $(shell sed -n 's/^ *image: *\(prom\/alertmanager:.*\)$$/\1/p' infra/docker-compose.yml)

.PHONY: all build $(SERVICES) test test-integration test-failover lint vet vulncheck proto proto-generate proto-check proto-ts-check proto-breaking monitoring-check up down seed-sim seed-staff alert-timeline docker clean

all: build

## build: compile every service binary into bin/
build: $(SERVICES)

$(SERVICES):
	CGO_ENABLED=0 go build -trimpath -o $(BIN_DIR)/$@ ./cmd/$@

## test: run all tests (race detector on by default; GOTESTFLAGS= to disable)
test:
	go test $(GOTESTFLAGS) ./...

## test-integration: run the tests that need the stack from `make up` (real Kong, Kafka, Postgres, Redis, ingest, persist, workers, api and alerts)
test-integration:
	INGEST_TEST_URL=$(INGEST_TEST_URL) TEST_PROMETHEUS_URL=$(TEST_PROMETHEUS_URL) \
		WORKERS_TEST_REDIS_ADDR=$(WORKERS_TEST_REDIS_ADDR) REDIS_TEST_CA_FILE="$(REDIS_TEST_CA_FILE)" \
		KAFKA_TEST_BROKERS=$(KAFKA_TEST_BROKERS) KAFKA_TEST_CA_FILE="$(KAFKA_TEST_CA_FILE)" API_TEST_URL=$(API_TEST_URL) INGEST_TEST_ENV_FILE="$(CURDIR)/infra/.env" \
		go test -count=1 -run Integration ./...

## test-failover: kill each Kafka node of the stack from `make up` in turn, check telemetry and alerts keep flowing, and that it rejoins (#137; stops and starts containers, so not alongside other tests)
# The test won't start a node's round with less than its worst case
# (nodeBudget, about 14 minutes) left, so the timeout allows three of them;
# a healthy run takes a few minutes.
test-failover:
	INGEST_TEST_URL=$(INGEST_TEST_URL) WORKERS_TEST_REDIS_ADDR=$(WORKERS_TEST_REDIS_ADDR) REDIS_TEST_CA_FILE="$(REDIS_TEST_CA_FILE)" \
		KAFKA_TEST_BROKERS=$(KAFKA_TEST_BROKERS) KAFKA_TEST_CA_FILE="$(KAFKA_TEST_CA_FILE)" INGEST_TEST_ENV_FILE="$(CURDIR)/infra/.env" \
		go test -count=1 -v -timeout 45m -run Failover ./internal/kafkafailover/

## vet: run go vet
vet:
	go vet ./...

## vulncheck: fail if the code calls anything with a known vulnerability (govulncheck, pinned in go.mod)
vulncheck:
	go tool govulncheck ./...

## lint: run golangci-lint
lint:
	golangci-lint run ./...

## proto: format and lint the Protobuf schemas, then generate Go, TypeScript, Dart and Python code into gen/
proto:
	buf format -w
	buf lint
	$(MAKE) proto-generate

# buf generate cleans its output directories, so the PEP 561 marker for the
# Python stubs is recreated in every package version after each generation.
proto-generate:
	buf generate
	for d in gen/python/src/pulsesync/*/; do touch "$${d}py.typed"; done

## proto-check: fail if the schemas are unformatted or gen/ is out of date
proto-check:
	buf format --diff --exit-code
	buf lint
	$(MAKE) proto-generate
	@if [ -n "$$(git status --porcelain -- gen)" ]; then \
		echo "gen/ is out of date; run 'make proto' and commit the result:"; \
		git status --porcelain -- gen; \
		exit 1; \
	fi

## proto-ts-check: fail if gen/ts's lockfile resolves from anywhere but registry.npmjs.org, or plain Node can't import the generated TypeScript (needs npm)
proto-ts-check:
	node scripts/check-lock-registry.mjs
	cd gen/ts && npm ci --ignore-scripts --no-audit --no-fund --registry=https://registry.npmjs.org/
	node scripts/check-ts-import.mjs

## proto-breaking: fail on breaking schema changes since BREAKING_AGAINST (default: main)
proto-breaking: export BREAKING_AGAINST := $(BREAKING_AGAINST)
proto-breaking:
	@git rev-parse --verify --quiet "$${BREAKING_AGAINST}^{commit}" >/dev/null || { \
		echo "proto-breaking: cannot resolve '$${BREAKING_AGAINST}' to a commit"; \
		exit 1; \
	}
	@if git ls-tree -r --name-only "$${BREAKING_AGAINST}" -- schemas | grep -q '\.proto$$'; then \
		buf breaking --against ".git#ref=$${BREAKING_AGAINST}"; \
	else \
		echo "proto-breaking: $${BREAKING_AGAINST} has no .proto files yet, nothing to compare"; \
	fi

## monitoring-check: check Prometheus's config and alert rules, run the rules' tests, and check Alertmanager's config and routes (needs Docker)
monitoring-check: AMTOOL = docker run --rm --entrypoint amtool -v "$(CURDIR)/infra/alertmanager:/etc/alertmanager/pulsesync:ro" $(ALERTMANAGER_IMAGE)
monitoring-check:
	@test -n "$(PROMETHEUS_IMAGE)" -a -n "$(ALERTMANAGER_IMAGE)" || \
		{ echo "monitoring-check: couldn't find the prom/prometheus and prom/alertmanager images in infra/docker-compose.yml" >&2; exit 1; }
	docker run --rm --entrypoint promtool -v "$(CURDIR)/infra/prometheus:/etc/prometheus:ro" $(PROMETHEUS_IMAGE) \
		check config /etc/prometheus/prometheus.yml
	docker run --rm --entrypoint promtool -v "$(CURDIR)/infra/prometheus:/etc/prometheus:ro" $(PROMETHEUS_IMAGE) \
		test rules /etc/prometheus/tests/pulsesync.test.yml
	$(AMTOOL) check-config /etc/alertmanager/pulsesync/alertmanager.yml
	$(AMTOOL) config routes test --config.file=/etc/alertmanager/pulsesync/alertmanager.yml \
		--verify.receivers=watchdog alertname=Watchdog severity=none
	$(AMTOOL) config routes test --config.file=/etc/alertmanager/pulsesync/alertmanager.yml \
		--verify.receivers=discord alertname=ServiceDown severity=critical
	$(AMTOOL) config routes test --config.file=/etc/alertmanager/pulsesync/alertmanager.yml \
		--verify.receivers=discord alertname=AlertDeliveryFailing severity=critical
	$(AMTOOL) config routes test --config.file=/etc/alertmanager/pulsesync/alertmanager.yml \
		--verify.receivers=discord alertname=TargetDown severity=warning

## up: start local infrastructure, create topics, migrate, register the simulated devices, build and start the services, then recreate Kong
up: override export PROJECT_NAME := $(project_name)
up:
	$(check_project_name)
	@sh infra/init-env.sh
	$(COMPOSE) up -d --wait --wait-timeout 180
	$(COMPOSE) run --rm kafka-init
	$(COMPOSE) run --rm migrate
	$(MAKE) seed-sim
	$(COMPOSE) --profile app up -d $(UP_BUILD) --wait --wait-timeout 120
# Kong came up above before ingest and api were up (or while they were
# being replaced). After its lookups for them had failed for minutes, as
# when the images are built from cold, Kong proxied to them but never
# reported them healthy (#75; the cause isn't confirmed). Recreated, it
# starts with every target up. A reload probably isn't enough (untested):
# nginx keeps the health checker's shared memory across one.
	$(COMPOSE) up -d --force-recreate --no-deps --wait --wait-timeout 120 kong

## seed-sim: register SIM_DEVICES simulated devices and patients (default 100) in SIM_WARDS wards (default 4); ingest sees new ones within 30 s
# As in seed-staff, the values reach psql through the environment, so shell
# syntax in them isn't run (make functions such as $(shell ...) in a value
# given to make still are, as with any make variable).
seed-sim: export SIM_DEVICES := $(SIM_DEVICES)
seed-sim: export SIM_PREFIX := $(SIM_PREFIX)
seed-sim: export SIM_WARDS := $(SIM_WARDS)
seed-sim:
	$(COMPOSE) exec -T -e SIM_DEVICES -e SIM_PREFIX -e SIM_WARDS timescaledb \
		sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v n="$$SIM_DEVICES" -v prefix="$$SIM_PREFIX" -v wards="$$SIM_WARDS"' < infra/seed-sim.sql

## seed-staff: allow a Firebase user to use the API: make seed-staff STAFF_UID=<Firebase UID> STAFF_EMAIL=<email> [STAFF_ROLE=clinician|viewer]
# The values reach psql through the environment, so shell syntax in them
# isn't run (make functions such as $(shell ...) still are).
seed-staff: export STAFF_UID := $(STAFF_UID)
seed-staff: export STAFF_EMAIL := $(STAFF_EMAIL)
seed-staff: export STAFF_ROLE := $(STAFF_ROLE)
seed-staff:
	@test -n "$$STAFF_UID" && test -n "$$STAFF_EMAIL" || { echo "usage: make seed-staff STAFF_UID=<Firebase UID> STAFF_EMAIL=<email> [STAFF_ROLE=clinician|viewer]"; exit 2; }
	$(COMPOSE) exec -T -e STAFF_UID -e STAFF_EMAIL -e STAFF_ROLE timescaledb \
		sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v uid="$$STAFF_UID" -v email="$$STAFF_EMAIL" -v role="$$STAFF_ROLE"' < infra/seed-staff.sql

## alert-timeline: print one alert's hops, sent_at to each phone's received_at: make alert-timeline [ALERT_ID=<id>] (default: the latest dispatched threshold alert)
# As in seed-staff, the ID reaches psql through the environment.
alert-timeline: export ALERT_ID := $(ALERT_ID)
alert-timeline:
	@$(COMPOSE) exec -T -e ALERT_ID timescaledb \
		sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v id="$$ALERT_ID"' < infra/alert-timeline.sql

## down: stop local infrastructure (data volumes are kept; see infra/README.md to wipe them).
## Uses the project name only, so it works even if infra/.env is missing.
down: override export PROJECT_NAME := $(project_name)
down:
	$(check_project_name)
	docker compose -p "$$PROJECT_NAME" down --remove-orphans

## docker: build a container image for every service, tagged as infra/docker-compose.yml names it
docker: override export PROJECT_NAME := $(project_name)
docker:
	$(check_project_name)
	@for s in $(SERVICES); do \
		docker build -f cmd/$$s/Dockerfile -t "localhost/$$PROJECT_NAME/$$s:dev" . || exit 1; \
	done

clean:
	rm -rf $(BIN_DIR)
