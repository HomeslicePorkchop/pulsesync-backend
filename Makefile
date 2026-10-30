# Keep in sync with the docker job's matrix in .github/workflows/ci.yml.
SERVICES := ingest workers alerts api
BIN_DIR  := bin
COMPOSE  := docker compose -f infra/docker-compose.yml

GOTESTFLAGS ?= -race

PROTO_FILES := $(shell find schemas -name '*.proto' 2>/dev/null)

.PHONY: all build $(SERVICES) test lint vet proto up down docker clean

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

## proto: lint the Protobuf schemas and generate Go code into gen/go
proto:
ifeq ($(strip $(PROTO_FILES)),)
	@echo "proto: no .proto files under schemas/, skipping"
else
	buf lint
	buf generate
endif

## up: start local infrastructure
up:
	$(COMPOSE) up -d

## down: stop local infrastructure
down:
	$(COMPOSE) down

## docker: build a container image for every service
docker:
	@for s in $(SERVICES); do \
		docker build -f cmd/$$s/Dockerfile -t pulsesync/$$s:dev . || exit 1; \
	done

clean:
	rm -rf $(BIN_DIR)
