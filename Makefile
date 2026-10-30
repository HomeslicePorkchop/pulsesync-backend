# Keep in sync with the docker job's matrix in .github/workflows/ci.yml.
SERVICES := ingest workers alerts api
BIN_DIR  := bin
COMPOSE  := docker compose -f infra/docker-compose.yml

GOTESTFLAGS ?= -race

# Git ref that proto-breaking compares the schemas against.
BREAKING_AGAINST ?= main

.PHONY: all build $(SERVICES) test lint vet proto proto-generate proto-check proto-breaking up down docker clean

all: build

## build: compile every service binary into bin/
build: $(SERVICES)

$(SERVICES):
	CGO_ENABLED=0 go build -trimpath -o $(BIN_DIR)/$@ ./cmd/$@

## test: run all tests (race detector on by default; GOTESTFLAGS= to disable)
test:
	go test $(GOTESTFLAGS) ./...

## vet: run go vet
vet:
	go vet ./...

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

## up: start local infrastructure and wait until every health check passes
up:
	@sh infra/init-env.sh
	$(COMPOSE) up -d --wait --wait-timeout 180
	$(COMPOSE) run --rm kafka-init
	$(COMPOSE) run --rm migrate

## down: stop local infrastructure (data volumes are kept; see infra/README.md to wipe them).
## Uses the project name only, so it works even if infra/.env is missing.
down:
	docker compose -p pulsesync down --remove-orphans

## docker: build a container image for every service
docker:
	@for s in $(SERVICES); do \
		docker build -f cmd/$$s/Dockerfile -t pulsesync/$$s:dev . || exit 1; \
	done

clean:
	rm -rf $(BIN_DIR)
