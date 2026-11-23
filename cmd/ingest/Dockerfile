# Build from the repo root: docker build -f cmd/ingest/Dockerfile .

# Go here must be at least go.mod's go line (the image sets GOTOOLCHAIN=local).
FROM golang:1.27.4-alpine3.24@sha256:70bd7ddea8b6cbe5d6943cde279d6b67feb10cc924fb9100d1d8757c1575b280 AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ingest ./cmd/ingest

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/ingest /ingest
USER nonroot:nonroot
# Redaction applies at every level, but production stays at info (docs/logging.md).
ENV LOG_LEVEL=info
# POST /v1/telemetry, and /healthz for Kong, on 8081; /metrics and /healthz on 9101.
EXPOSE 8081 9101
ENTRYPOINT ["/ingest"]
