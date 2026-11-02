# syntax=docker/dockerfile:1
# Build from the repo root: docker build -f cmd/alerts/Dockerfile .

FROM golang:1.27.3-alpine3.24 AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/alerts ./cmd/alerts

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/alerts /alerts
USER nonroot:nonroot
# Redaction applies at every level, but production stays at info (docs/logging.md).
ENV LOG_LEVEL=info
ENTRYPOINT ["/alerts"]
