# Build from the repo root: docker build -f cmd/persist/Dockerfile .

# Go here must be at least go.mod's go line (the image sets GOTOOLCHAIN=local).
FROM golang:1.27.5-alpine3.24@sha256:73ccbb50bd7aee45389a12248d61e76f144a841429551fd6208201b535b09868 AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY . .
RUN --mount=type=cache,target=/go/pkg/mod \
    --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/persist ./cmd/persist

FROM gcr.io/distroless/static-debian12:nonroot@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab
COPY --from=build /out/persist /persist
USER nonroot:nonroot
# Redaction applies at every level, but production stays at info (docs/logging.md).
ENV LOG_LEVEL=info
# /metrics and /healthz on 9102.
EXPOSE 9102
ENTRYPOINT ["/persist"]
