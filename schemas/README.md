# schemas

Protobuf definitions for every message that crosses a service boundary, in package `pulsesync.v1`:

| File | Messages |
| --- | --- |
| `pulsesync/v1/telemetry.proto` | `TelemetryFrame`: one device reading (simulator → ingest) |
| `pulsesync/v1/alert.proto` | `Alert`, `AlertCleared`, `HopTimestamps`, `Metric`, `Severity`: threshold and device disconnect alerts, their clears, and per-hop latency timestamps |
| `pulsesync/v1/device_status.proto` | `DeviceStatus`, `DeviceState`: device online/disconnected changes |
| `pulsesync/v1/live.proto` | `LiveRequest`, `LiveEvent` and their parts: the API's live WebSocket feed (`GET /v1/live`) |

Vitals carry their unit in the field name (`heart_rate_bpm`, `spo2_percent`, `temperature_celsius`) and are `optional double`, so a missing reading is distinguishable from zero and values copy exactly into `Alert.value`. All timestamps are `google.protobuf.Timestamp`.

## Workflow

- `make proto` formats and lints the schemas, then regenerates Go, TypeScript, Dart and Python code into `gen/` (see [gen/README.md](../gen/README.md) for how each consumer depends on it). Commit the regenerated code with the schema change.
- CI runs `make proto-check`, which fails if the schemas are unformatted, fail `buf lint` (STANDARD rules), or `gen/` doesn't match a fresh generation.
- CI also runs `make proto-ts-check` (needs npm), which imports the generated TypeScript with plain Node.
- CI runs `make proto-breaking`, which fails on wire- or source-breaking changes (`buf breaking`, FILE rules) compared with the PR's base. To make a breaking change, add a new package version (`pulsesync.v2`) instead of editing `v1`.

`roundtrip_test.go` checks that the generated Go code encodes and decodes each message.
