# syntax=docker/dockerfile:1
# Build from the repo root: docker build -f cmd/ingest/Dockerfile .

FROM golang:1.27.3-alpine3.24 AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingest ./cmd/ingest

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/ingest /ingest
USER nonroot:nonroot
# Redaction applies at every level, but production stays at info (docs/logging.md).
ENV LOG_LEVEL=info
# POST /v1/telemetry on 8081; /metrics and /healthz on 9101.
EXPOSE 8081 9101
ENTRYPOINT ["/ingest"]
