# Keep in sync with the docker job's matrix in .github/workflows/ci.yml.
SERVICES := ingest persist workers alerts api
BIN_DIR  := bin
COMPOSE  = docker compose $(compose_args)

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
# The CA of TimescaleDB's TLS certificates, created by `make up` (#167).
POSTGRES_TEST_CA_FILE   ?= $(CURDIR)/infra/pg-tls/ca.pem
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

# Which part of the stack up, seed-sim and the psql targets act on (#176;
# see "Running the parts on separate hosts" in infra/README.md): empty for
# the whole local stack, infra/docker-compose.yml; data for a data VM
# (compose.data.yml with compose.data-vm.yml); app for an app VM
# (compose.app.yml with compose.app-vm.yml). The part files have no project
# name of their own, so they're given project_name, through the environment
# as PULSESYNC_PROJECT_NAME, so a name read from infra/.env is never run.
# Set with =, not ?=, so only a value on the command line selects a part,
# never a PART exported for something else; checked here, so no target
# runs with a part that doesn't exist.
# One word or none: "data app" or "app " would match no part's checks.
PART =
override PART := $(strip $(PART))
ifneq ($(filter-out data app,$(PART))$(word 2,$(PART)),)
$(error PART "$(PART)" must be empty (the whole local stack), data or app)
endif
# A part's compose files need its addresses: without them compose can't load
# the files, and then `ps`, `stop` and `exec` don't fail but act on the
# project infra/.env names, ignoring -p. So no target runs without them.
ifeq ($(PART),data)
ifeq ($(and $(call env_setting,DATA_BIND_IP,),$(call env_setting,APP_1_IP,),$(call env_setting,APP_2_IP,)),)
$(error PART=data needs DATA_BIND_IP, the data VM's private address, and APP_1_IP and APP_2_IP, the app VMs', in infra/.env (see infra/README.md))
endif
endif
ifeq ($(PART),app)
ifeq ($(and $(call env_setting,DATA_HOST_IP,),$(call env_setting,APP_BIND_IP,),$(call env_setting,APP_PEER_IP,)),)
$(error PART=app needs DATA_HOST_IP, APP_BIND_IP and APP_PEER_IP (the other app VM's address, #198), in infra/.env (see infra/README.md))
endif
endif
export PULSESYNC_PROJECT_NAME := $(project_name)
compose_args_      := -f infra/docker-compose.yml
compose_args_data  := -p "$$PULSESYNC_PROJECT_NAME" -f infra/compose.data.yml -f infra/compose.data-vm.yml
compose_args_app   := -p "$$PULSESYNC_PROJECT_NAME" -f infra/compose.app.yml -f infra/compose.app-vm.yml
compose_args        = $(compose_args_$(PART))
# The addresses a part publishes on, or reaches the data VM at, found as the
# host ports are and passed through the environment like the project name.
# Each must be a private IPv4 address (10/8, 172.16/12, 192.168/16, or
# 127/8 to try the parts on one machine): never 0.0.0.0, which would publish
# the data stores, or Kong, on every interface, nor a public address.
# DATA_HOST_IP, and the data VM's APP_1_IP and APP_2_IP (the app VMs, which
# its Prometheus scrapes, #178), may also be host-gateway, compose's name for
# this host, to try the parts on one machine with Docker Desktop (see
# infra/README.md).
check_part = @check_ip() { printf '%s\n' "$$2" | grep -Eqx '(10\.[0-9]{1,3}|172\.(1[6-9]|2[0-9]|3[01])|192\.168|127\.[0-9]{1,3})\.[0-9]{1,3}\.[0-9]{1,3}' \
		&& ! printf '%s\n' "$$2" | grep -Eq '(^|\.)(25[6-9]|2[6-9][0-9]|[3-9][0-9]{2}|0[0-9])' \
		|| { echo "$$1 \"$$2\" must be a private IPv4 address (10/8, 172.16/12, 192.168/16 or 127/8; see infra/README.md)" >&2; exit 2; }; }; \
	case "$$CHECK_PART" in \
	"") if [ -n "$$CHECK_DATA_BIND_IP$$CHECK_DATA_HOST_IP$$CHECK_APP_BIND_IP$$CHECK_APP_1_IP$$CHECK_APP_2_IP" ]; then \
		echo "infra/.env sets DATA_BIND_IP, DATA_HOST_IP, APP_BIND_IP, APP_1_IP or APP_2_IP, so this is a data or an app VM: use make up PART=data or PART=app (see infra/README.md)" >&2; exit 2; fi;; \
	data) check_ip DATA_BIND_IP "$$CHECK_DATA_BIND_IP"; \
		for v in APP_1_IP APP_2_IP; do eval "a=\$$CHECK_$$v"; [ "$$a" = host-gateway ] || check_ip "$$v" "$$a"; done; \
		if docker info --format '{{json .SecurityOptions}}' 2>/dev/null | grep -q rootless; then \
			echo "a data VM needs rootful Docker with its iptables rules (see infra/README.md): rootless Docker hides remote clients' addresses from TimescaleDB" >&2; exit 2; fi;; \
	app) check_ip APP_BIND_IP "$$CHECK_APP_BIND_IP"; \
		check_ip APP_PEER_IP "$$CHECK_APP_PEER_IP"; \
		[ "$$CHECK_DATA_HOST_IP" = host-gateway ] || check_ip DATA_HOST_IP "$$CHECK_DATA_HOST_IP"; \
		for f in infra/.env infra/kafka-tls/ca.pem infra/redis-tls/ca.pem infra/pg-tls/ca/ca.pem; do \
			[ -f "$$f" ] || { echo "$$f is missing: an app VM uses the data VM's CAs and its own infra/.env (infra/app-env.sh; see infra/README.md)" >&2; exit 2; }; \
		done; \
		sh infra/check-app-vm.sh;; \
	*) echo "PART \"$$CHECK_PART\" must be empty, data or app" >&2; exit 2;; \
	esac
check_project_name = @case "$$PROJECT_NAME" in ""|[-_]*|*[-_]|*[!a-z0-9_-]*) \
	echo "COMPOSE_PROJECT_NAME \"$$PROJECT_NAME\" is invalid: use lowercase letters, digits, - and _, starting and ending with a letter or digit (see infra/README.md)" >&2; exit 2;; esac

# Where cloud-registry and cloud-push put the service images (#156; see
# infra/README.md): an Artifact Registry Docker repository in GCP_REGION,
# which the VMs' service account may pull from. Set with =, not ?=, so only a
# value on the command line (make cloud-push GCP_PROJECT=...) changes them,
# never a GCP_PROJECT exported for something else. Passed to infra/cloud/*.sh
# through the environment, so a value is never run by the shell.
GCP_PROJECT            = pulsesync-48c25
GCP_REGION             = us-east1
GCP_REPOSITORY         = pulsesync
GCP_VM_SERVICE_ACCOUNT = pulsesync-alerts@$(GCP_PROJECT).iam.gserviceaccount.com
# The deployment cloud-up creates (#180; infra/cloud/layout.sh): the zone,
# the VMs' machine types, and the monthly budget alert in US dollars (0 for
# none). CLOUD_DRY_RUN=1 (on the command line or in the environment) prints
# what cloud-up or cloud-down would change instead.
GCP_ZONE               = $(GCP_REGION)-b
CLOUD_DATA_MACHINE     = e2-standard-8
CLOUD_APP_MACHINE      = e2-standard-8
CLOUD_SIM_MACHINE      = e2-standard-8
CLOUD_BUDGET_USD       = 300
CLOUD_DRY_RUN         ?=
# The hosted dashboard's hosts, the only browser origins the cloud API
# accepts (#179): Firebase Hosting's two for the project.
CLOUD_DASHBOARD_HOSTS  = $(GCP_PROJECT).web.app,$(GCP_PROJECT).firebaseapp.com

# The images compose runs (#156), found as the host ports are. Left empty
# (or only PULSESYNC_PULL_POLICY=never), localhost/<project>/<service>:dev,
# built here and never pulled. Once the repository, the tag or a pulling
# policy is set, they must name images `make cloud-push` pushed: a regional
# Artifact Registry repository, a full commit hash and a pull policy that
# pulls (never is refused). And `make up` must neither build them nor stop
# compose pulling them: UP_BUILD must be "--no-build" or "--no-build --pull
# always". Building would put the worktree under the registry's name, and a
# local image with that name would then run instead of the pushed one. The
# check also stops a typo from pulling <name>/<service> from Docker Hub.
image_repo  := $(call env_setting,PULSESYNC_IMAGE_REPO,)
image_tag   := $(call env_setting,PULSESYNC_IMAGE_TAG,)
pull_policy := $(call env_setting,PULSESYNC_PULL_POLICY,)
check_images = @if [ -n "$$CHECK_IMAGE_REPO$$CHECK_IMAGE_TAG" ] || { [ -n "$$CHECK_PULL_POLICY" ] && [ "$$CHECK_PULL_POLICY" != never ]; }; then \
	[ "$$(printf '%s' "$$CHECK_IMAGE_REPO$$CHECK_IMAGE_TAG$$CHECK_PULL_POLICY" | wc -l)" -eq 0 ] \
		|| { echo "PULSESYNC_IMAGE_REPO, PULSESYNC_IMAGE_TAG and PULSESYNC_PULL_POLICY must each be one line" >&2; exit 2; }; \
	printf '%s\n' "$$CHECK_IMAGE_REPO" | grep -Eqx '[a-z][a-z0-9-]*[0-9]-docker\.pkg\.dev/[a-z][a-z0-9-]{4,28}[a-z0-9]/[a-z]([a-z0-9-]{0,61}[a-z0-9])?' \
		|| { echo "PULSESYNC_IMAGE_REPO \"$$CHECK_IMAGE_REPO\" isn't a regional Artifact Registry repository like us-east1-docker.pkg.dev/pulsesync-48c25/pulsesync (multi-region ones aren't accepted; see infra/README.md)" >&2; exit 2; }; \
	printf '%s\n' "$$CHECK_IMAGE_TAG" | grep -Eqx '[0-9a-f]{40}' \
		|| { echo "PULSESYNC_IMAGE_TAG \"$$CHECK_IMAGE_TAG\" isn't a full commit hash (git rev-parse HEAD)" >&2; exit 2; }; \
	case "$$CHECK_PULL_POLICY" in missing|always) ;; *) \
		echo "PULSESYNC_PULL_POLICY \"$$CHECK_PULL_POLICY\" must be always or missing when running pushed images" >&2; exit 2;; esac; \
	case "$$CHECK_UP_BUILD" in "--no-build"|"--no-build --pull always") ;; *) \
		echo "when running pushed images, UP_BUILD must be \"--no-build\" or \"--no-build --pull always\", so they're pulled rather than built here (got \"$$CHECK_UP_BUILD\")" >&2; exit 2;; esac; \
	fi

# Git ref that proto-breaking compares the schemas against.
BREAKING_AGAINST ?= main

# The images monitoring-check runs promtool and amtool from: compose's pinned ones.
PROMETHEUS_IMAGE   := $(shell sed -n 's/^ *image: *\(prom\/prometheus:.*\)$$/\1/p' infra/compose.data.yml)
ALERTMANAGER_IMAGE := $(shell sed -n 's/^ *image: *\(prom\/alertmanager:.*\)$$/\1/p' infra/compose.data.yml)
# The image redis-ports-check runs ports.sh in: the Redis servers' pinned one.
REDIS_IMAGE        := $(shell sed -n 's/^ *image: *\(redis:.*\)$$/\1/p' infra/compose.data.yml | head -n 1)

.PHONY: all build $(SERVICES) parts-check redis-ports-check test test-integration test-failover test-db-failover db-roles lint vet vulncheck proto proto-generate proto-check proto-ts-check proto-breaking monitoring-check up down seed-sim seed-staff alert-timeline redeploy docker cloud-registry cloud-push cloud-up cloud-down cloud-staff clean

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
		WORKERS_TEST_REDIS_ADDR=$(WORKERS_TEST_REDIS_ADDR) REDIS_TEST_CA_FILE="$(REDIS_TEST_CA_FILE)" POSTGRES_TEST_CA_FILE="$(POSTGRES_TEST_CA_FILE)" \
		KAFKA_TEST_BROKERS=$(KAFKA_TEST_BROKERS) KAFKA_TEST_CA_FILE="$(KAFKA_TEST_CA_FILE)" API_TEST_URL=$(API_TEST_URL) INGEST_TEST_ENV_FILE="$(CURDIR)/infra/.env" \
		go test -count=1 -run Integration ./...

## test-failover: stop one copy of each app service and of Kong, then kill each Kafka node, in turn, then redeploy ingest, the API and Kong a copy at a time, under the stack from `make up`; check telemetry and alerts keep flowing, with no false disconnects, and that each rejoins (#137, #138, #161; stops, starts and replaces containers, so not alongside other tests)
# No test starts a round with less than its worst case left (appBudget,
# 13-14 minutes per service; nodeBudget, about 14 per Kafka node; the
# redeploy test's about 25 minutes), so the timeout allows every round of
# all three, about 2 hours 35 minutes in all; a healthy run takes about 14
# minutes.
test-failover:
	INGEST_TEST_URL=$(INGEST_TEST_URL) WORKERS_TEST_REDIS_ADDR=$(WORKERS_TEST_REDIS_ADDR) REDIS_TEST_CA_FILE="$(REDIS_TEST_CA_FILE)" POSTGRES_TEST_CA_FILE="$(POSTGRES_TEST_CA_FILE)" \
		KAFKA_TEST_BROKERS=$(KAFKA_TEST_BROKERS) KAFKA_TEST_CA_FILE="$(KAFKA_TEST_CA_FILE)" INGEST_TEST_ENV_FILE="$(CURDIR)/infra/.env" \
		go test -count=1 -v -timeout 180m -run Failover ./internal/failover/

## test-db-failover: kill, then freeze, the TimescaleDB primary of the stack from `make up` under load, check the standby takes over, nothing stored is lost, threshold edits reach the workers, and the old primary rejoins, printing the failover time; then check the primary keeps running with etcd's quorum lost (#140; stops and starts containers, so not alongside other tests)
test-db-failover:
	INGEST_TEST_URL=$(INGEST_TEST_URL) TEST_PROMETHEUS_URL=$(TEST_PROMETHEUS_URL) WORKERS_TEST_REDIS_ADDR=$(WORKERS_TEST_REDIS_ADDR) REDIS_TEST_CA_FILE="$(REDIS_TEST_CA_FILE)" POSTGRES_TEST_CA_FILE="$(POSTGRES_TEST_CA_FILE)" \
		KAFKA_TEST_BROKERS=$(KAFKA_TEST_BROKERS) KAFKA_TEST_CA_FILE="$(KAFKA_TEST_CA_FILE)" INGEST_TEST_ENV_FILE="$(CURDIR)/infra/.env" \
		go test -count=1 -v -timeout 20m -run "Failover|Failsafe" ./internal/dbfailover/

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
		{ echo "monitoring-check: couldn't find the prom/prometheus and prom/alertmanager images in infra/compose.data.yml" >&2; exit 1; }
	@# With each set of app-tier jobs (#178): the local stack's and a data VM's.
	for f in local vms; do \
		docker run --rm --entrypoint promtool -v "$(CURDIR)/infra/prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro" \
			-v "$(CURDIR)/infra/prometheus/rules:/etc/prometheus/rules:ro" \
			-v "$(CURDIR)/infra/prometheus/scrape/$$f.yml:/etc/prometheus/scrape/apps.yml:ro" $(PROMETHEUS_IMAGE) \
			check config /etc/prometheus/prometheus.yml || exit 1; \
	done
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
	$(AMTOOL) config routes test --config.file=/etc/alertmanager/pulsesync/alertmanager.yml \
		--verify.receivers=discord alertname=AppVMDown severity=warning

## redis-ports-check: test infra/redis/ports.sh's port lookups and its rewriting of the old ports saved in Redis's volumes, in the pinned Redis image (#176; needs Docker)
redis-ports-check:
	@test -n "$(REDIS_IMAGE)" || { echo "redis-ports-check: couldn't find the redis image in infra/compose.data.yml" >&2; exit 1; }
	docker run --rm --entrypoint sh -v "$(CURDIR)/infra/redis:/t:ro" $(REDIS_IMAGE) /t/ports-test.sh

## parts-check: check the data VM's and app VMs' compose configs fit together and publish only on their private addresses (#176; needs infra/.env, from make up)
parts-check:
	python3 -B infra/check-parts.py

## up: start local infrastructure, create topics, migrate, register the simulated devices, build and start the services, then recreate Kong; PART=data or PART=app starts one part on its own VM (see infra/README.md)
up: override export PROJECT_NAME := $(project_name)
up: override export CHECK_IMAGE_REPO := $(image_repo)
up: override export CHECK_IMAGE_TAG := $(image_tag)
up: override export CHECK_PULL_POLICY := $(pull_policy)
up: override export CHECK_UP_BUILD := $(UP_BUILD)
up: override export CHECK_PART := $(PART)
up: override export CHECK_DATA_BIND_IP := $(call env_setting,DATA_BIND_IP,)
up: override export CHECK_APP_BIND_IP := $(call env_setting,APP_BIND_IP,)
up: override export CHECK_APP_PEER_IP := $(call env_setting,APP_PEER_IP,)
up: override export CHECK_DATA_HOST_IP := $(call env_setting,DATA_HOST_IP,)
up: override export CHECK_APP_1_IP := $(call env_setting,APP_1_IP,)
up: override export CHECK_APP_2_IP := $(call env_setting,APP_2_IP,)
up:
	$(check_project_name)
	$(check_part)
	$(check_images)
ifneq ($(PART),app)
# An app VM keeps the data VM's settings and CAs instead: generating its own
# would give it passwords and certificates the data VM doesn't know.
	@sh infra/init-env.sh
# Also runs etcd-init, before the TimescaleDB nodes start (#140).
	$(COMPOSE) up -d --wait --wait-timeout 180
	$(COMPOSE) run --rm kafka-init
	$(COMPOSE) run --rm migrate
	$(COMPOSE) run --rm db-init
	$(MAKE) seed-sim
endif
ifneq ($(PART),data)
	$(COMPOSE) --profile app up -d $(UP_BUILD) --wait --wait-timeout 120
endif
ifeq ($(PART),)
# Kong came up above before ingest and api were up (or while they were
# being replaced). After its lookups for them had failed for minutes, as
# when the images are built from cold, Kong proxied to them but never
# reported them healthy (#75; the cause isn't confirmed). Replaced, it
# starts with every target up. A reload probably isn't enough (untested):
# nginx keeps the health checker's shared memory across one. Each Kong is
# replaced in turn (#161), so lb always has one to send to. An app VM's
# Kong starts with the services, in one `up`; it publishes a port, so it
# can't have a second copy to replace it with.
	COMPOSE_FILE=infra/docker-compose.yml REDEPLOY_FORCE=1 sh infra/redeploy.sh kong
endif

## redeploy: replace the out-of-date copies of the app services and Kong one at a time, so none is ever without a running copy (#161): make redeploy [REDEPLOY_SERVICES="ingest api"] [REDEPLOY_FORCE=1, to replace every copy]
# Builds the images first, as make up does (UP_BUILD="--no-build" to skip,
# e.g. with pushed images; see infra/README.md). Doesn't touch Kafka, the
# databases or lb, and doesn't migrate: use make up for those.
redeploy: override export PROJECT_NAME := $(project_name)
redeploy: override export CHECK_IMAGE_REPO := $(image_repo)
redeploy: override export CHECK_IMAGE_TAG := $(image_tag)
redeploy: override export CHECK_PULL_POLICY := $(pull_policy)
redeploy: override export CHECK_UP_BUILD := $(UP_BUILD)
redeploy: export REDEPLOY_FORCE := $(REDEPLOY_FORCE)
redeploy: override export CHECK_PART := $(PART)
redeploy:
	$(check_project_name)
	@[ -z "$$CHECK_PART" ] || { echo "make redeploy is for the local stack: on an app VM, make up PART=app replaces the copies (see infra/README.md)" >&2; exit 2; }
	$(check_images)
	@sh infra/init-env.sh
	@case " $(UP_BUILD) " in *" --no-build "*) ;; *) $(COMPOSE) --profile app build $(REDEPLOY_SERVICES);; esac
	COMPOSE_FILE=infra/docker-compose.yml sh infra/redeploy.sh $(REDEPLOY_SERVICES)

# The psql targets run psql in a running TimescaleDB node's container, and
# it connects to whichever node is the primary (infra/timescaledb/psql.sh,
# #140), so they work with either node stopped.
db_node = "$$($(COMPOSE) ps --status running --format '{{.Service}}' timescaledb-1 timescaledb-2 2>/dev/null | head -n 1 | grep . || echo timescaledb-1)"
db_psql = sh /etc/patroni/psql.sh

## seed-sim: register SIM_DEVICES simulated devices and patients (default 100) in SIM_WARDS wards (default 4); ingest sees new ones within 30 s
# As in seed-staff, the values reach psql through the environment, so shell
# syntax in them isn't run (make functions such as $(shell ...) in a value
# given to make still are, as with any make variable).
seed-sim: export SIM_DEVICES := $(SIM_DEVICES)
seed-sim: export SIM_PREFIX := $(SIM_PREFIX)
seed-sim: export SIM_WARDS := $(SIM_WARDS)
seed-sim:
	$(COMPOSE) exec -T -e SIM_DEVICES -e SIM_PREFIX -e SIM_WARDS $(db_node) \
		sh -c '$(db_psql) -q -v n="$$SIM_DEVICES" -v prefix="$$SIM_PREFIX" -v wards="$$SIM_WARDS"' < infra/seed-sim.sql

## seed-staff: allow a Firebase user to use the API: make seed-staff STAFF_UID=<Firebase UID> STAFF_EMAIL=<email> [STAFF_ROLE=clinician|viewer]
# The values reach psql through the environment, so shell syntax in them
# isn't run (make functions such as $(shell ...) still are).
seed-staff: export STAFF_UID := $(STAFF_UID)
seed-staff: export STAFF_EMAIL := $(STAFF_EMAIL)
seed-staff: export STAFF_ROLE := $(STAFF_ROLE)
seed-staff:
	@test -n "$$STAFF_UID" && test -n "$$STAFF_EMAIL" || { echo "usage: make seed-staff STAFF_UID=<Firebase UID> STAFF_EMAIL=<email> [STAFF_ROLE=clinician|viewer]"; exit 2; }
	$(COMPOSE) exec -T -e STAFF_UID -e STAFF_EMAIL -e STAFF_ROLE $(db_node) \
		sh -c '$(db_psql) -q -v uid="$$STAFF_UID" -v email="$$STAFF_EMAIL" -v role="$$STAFF_ROLE"' < infra/seed-staff.sql

## alert-timeline: print one alert's hops, sent_at to each phone's received_at: make alert-timeline [ALERT_ID=<id>] (default: the latest dispatched threshold alert)
# As in seed-staff, the ID reaches psql through the environment.
alert-timeline: export ALERT_ID := $(ALERT_ID)
alert-timeline:
	@$(COMPOSE) exec -T -e ALERT_ID $(db_node) \
		sh -c '$(db_psql) -q -v id="$$ALERT_ID"' < infra/alert-timeline.sql

## db-roles: show which TimescaleDB node is the primary, and the standby's lag (patronictl list)
db-roles:
	@$(COMPOSE) exec -T $(db_node) patronictl -c /etc/patroni/patroni.yml list

## down: stop local infrastructure (data volumes are kept; see infra/README.md to wipe them).
## Uses the project name only, so it works even if infra/.env is missing.
down: override export PROJECT_NAME := $(project_name)
down:
	$(check_project_name)
	docker compose -p "$$PROJECT_NAME" down --remove-orphans

## docker: build a container image for every service, tagged as infra/docker-compose.yml names it by default (localhost/<project>/<service>:dev)
docker: override export PROJECT_NAME := $(project_name)
docker:
	$(check_project_name)
	@for s in $(SERVICES); do \
		docker build -f cmd/$$s/Dockerfile -t "localhost/$$PROJECT_NAME/$$s:dev" . || exit 1; \
	done

## cloud-registry: create the Artifact Registry repository for the images and let the VMs' service account pull from it (safe to re-run)
cloud-registry cloud-push: export GCP_PROJECT := $(GCP_PROJECT)
cloud-registry cloud-push: export GCP_REGION := $(GCP_REGION)
cloud-registry cloud-push: export GCP_REPOSITORY := $(GCP_REPOSITORY)
cloud-registry cloud-push: export GCP_VM_SERVICE_ACCOUNT := $(GCP_VM_SERVICE_ACCOUNT)
cloud-registry:
	infra/cloud/registry.sh

## cloud-push: on a clean, pushed commit, run vulncheck with the images' Go, then build the images for linux/amd64 and push them tagged with the commit
# make runs a recipe line that names $(MAKE) even under -n, so a dry run
# would push; calling it through another variable keeps -n a dry run.
cloud-push: cloud_push_make := $(MAKE)
cloud-push:
	commit=$$(infra/cloud/push.sh check) && \
		GOWORK=off $(cloud_push_make) vulncheck && \
		infra/cloud/push.sh push "$$commit"

## cloud-up: create (or bring up to date) the GCP deployment from a clean, pushed commit whose images cloud-push pushed: VMs, network, firewall, the stack, and an HTTPS load balancer at https://<ip>.sslip.io (asks first; costs money while it runs; see infra/README.md)
## cloud-down: delete the GCP deployment, its data included, keeping the static IP, the registry and the budget (asks first)
cloud-up cloud-down: export GCP_PROJECT := $(GCP_PROJECT)
cloud-up cloud-down: export GCP_REGION := $(GCP_REGION)
cloud-up cloud-down: export GCP_REPOSITORY := $(GCP_REPOSITORY)
cloud-up cloud-down: export GCP_VM_SERVICE_ACCOUNT := $(GCP_VM_SERVICE_ACCOUNT)
cloud-up cloud-down: export GCP_ZONE := $(GCP_ZONE)
cloud-up cloud-down: export CLOUD_DATA_MACHINE := $(CLOUD_DATA_MACHINE)
cloud-up cloud-down: export CLOUD_APP_MACHINE := $(CLOUD_APP_MACHINE)
cloud-up cloud-down: export CLOUD_SIM_MACHINE := $(CLOUD_SIM_MACHINE)
cloud-up cloud-down: export CLOUD_BUDGET_USD := $(CLOUD_BUDGET_USD)
cloud-up cloud-down: export CLOUD_DRY_RUN := $(CLOUD_DRY_RUN)
cloud-up cloud-down: export CLOUD_DASHBOARD_HOSTS := $(CLOUD_DASHBOARD_HOSTS)
cloud-up:
	infra/cloud/up.sh
cloud-down:
	infra/cloud/down.sh

## cloud-staff: allow a Firebase user to use the cloud deployment's API, or change their role: make cloud-staff STAFF_UID=<Firebase UID> STAFF_EMAIL=<email> STAFF_ROLE=clinician|viewer (required: no default)
cloud-staff: export GCP_PROJECT := $(GCP_PROJECT)
cloud-staff: export GCP_REGION := $(GCP_REGION)
cloud-staff: export GCP_REPOSITORY := $(GCP_REPOSITORY)
cloud-staff: export GCP_VM_SERVICE_ACCOUNT := $(GCP_VM_SERVICE_ACCOUNT)
cloud-staff: export GCP_ZONE := $(GCP_ZONE)
cloud-staff: export CLOUD_DRY_RUN := $(CLOUD_DRY_RUN)
cloud-staff: export STAFF_UID := $(STAFF_UID)
cloud-staff: export STAFF_EMAIL := $(STAFF_EMAIL)
# Not seed-staff's clinician default (STAFF_ROLE ?= above): for the shared
# deployment the role must be given, so re-running this to fix an email
# can't quietly promote a viewer.
cloud-staff: export STAFF_ROLE := $(if $(filter file,$(origin STAFF_ROLE)),,$(STAFF_ROLE))
cloud-staff:
	infra/cloud/staff.sh

clean:
	rm -rf $(BIN_DIR)
