# Logging policy

PulseSync handles patient vitals, so logs must not carry protected health information (PHI) or secrets in readable form. Every service logs JSON to stdout through `internal/logging`, which redacts what it can recognise, at **every log level**: raising `LOG_LEVEL` to `debug` adds log lines but doesn't switch redaction off.

The logger is a safety net, not a guarantee. It can only act on attribute keys and value types it sees, so the [rules for code](#rules-for-code) below still matter. And even fully redacted logs are **pseudonymised patient data**, not anonymous data: a hashed patient ID next to an alert's metric and time still describes one patient's health. Treat logs as sensitive: restrict who can read them and how long they're kept.

## What the logger does

### By key

Attributes are rewritten by key. Keys are compared case-insensitively, ignoring everything except ASCII letters and digits, so `api_key`, `apiKey`, `X-Api-Key`, `api key` and `api:key` are treated the same.

| Category | Keys | Logged as |
| --- | --- | --- |
| Secrets | any key containing `password`, `passwd`, `secret`, `token`, `apikey`, `auth`, `bearer`, `jwt`, `session`, `cookie`, `credential`, `privatekey` or `dsn` | `[REDACTED]` |
| Vitals | any key containing `heartrate`, `spo2` or `temperature`; or exactly `hr` | `[REDACTED]` |
| Personal details | any key containing `displayname`; or exactly `ward` | `[REDACTED]` |
| Identifiers | any key containing `patientid` or `deviceid` (so `patient_ids` too) | keyed hash, e.g. `h:3f9a0c1d2e4b5a69`; a slice of IDs becomes a slice of hashes. A `[]byte` is hashed as one ID and pointers are followed; any other composite value is `[REDACTED]`. A named type is hashed by its underlying value, not its `String()` output, so log an ID type the same way everywhere (e.g. always `id.String()`) |
| Everything else | | by value type, below |

The rules apply through groups as well. A member of `slog.Group("password", ...)` is redacted, and a member of `slog.Group("patient_id", ...)` is hashed. Inside a group named `patient`, `id` is hashed and every other member is redacted. Inside a group named `device`, `id` is hashed and the other members follow the normal rules. This includes the groups that `slog.LogValuer` implementations return.

### By value type

For keys not matched above:

- **Logged as-is:** built-in strings, numbers and booleans, slices of those, times and durations.
- **Errors** are logged as their `Error()` text, even if the type has its own JSON encoding.
- **Protobuf messages** (alone or in a slice) are rendered field by field, as described below. Protobuf enums are logged by name, or by number if the value isn't in the schema.
- **Everything else is redacted** and shows its type, e.g. `[REDACTED http.Header]`. This covers structs, maps, interfaces, `[]byte`, slices of composite values, and named types, even named strings (`type Note string`), since a named type can encode itself with its own `MarshalJSON` or `MarshalText`. The point is that nobody can log a request, a header map or a whole struct by accident. To log some of its contents, pick the fields, convert to a built-in type, or give the type a `LogValue` method.

### Protobuf messages

Logging a `pulsesync.v1` message (`slog.Any("frame", frame)`, or a slice of them) renders it with an **allowlist**:

- only these fields are logged as-is: `TelemetryFrame.seq`, `sent_at`, `ingested_at`; `Alert.alert_id`, `metric`, `severity`, `window`, `hops`; `AlertCleared.alert_id`, `metric`, `severity`, `window`, `cleared_at`; every `HopTimestamps` field; `DeviceStatus.state`, `last_seen_at`, `detected_at`;
- `patient_id` and `device_id` are hashed;
- **every other field is redacted**, including `value`, `threshold` and all vitals. Fields are matched by full name (`pulsesync.v1.Alert.metric`), so a new field, or a same-named field in another message, stays redacted until it's added to `safeProtoFields` in `internal/logging/redact.go`;
- unset fields are omitted, enums are shown by name, timestamps as RFC 3339, durations like `30s`, a message with no fields set as `{}`, and a nil message as `null`;
- a slice of messages is logged as an object keyed by index (`"0"`, `"1"`, ...). Only the first 20 are rendered; a longer slice adds `"len"` with its full length. An empty slice is `[]`.

`TestNoProtoFieldLeaks` finds every `pulsesync.v1` message in the Protobuf registry, fills every field with a unique value and fails if a non-allowlisted value reaches the output. New messages and fields are covered automatically.

### What it can't see

- The **message text**: `log.Info("frame from " + id)`.
- **Error text**: errors are logged as their text, so whatever it contains is logged. That includes `fmt.Errorf("bad frame %v", frame)` and errors from decoders. For example, `protojson.Unmarshal` errors echo the offending input, such as `invalid value for double field heartRateBpm: "131.25x"`.
- **Values under a harmless-looking key** that the type rules let through, such as a string: `slog.String("v", spo2)`.

## Identifier hashes

`patient_id` and `device_id` are replaced with `h:` plus the first 16 hex characters of HMAC-SHA256(`LOG_HASH_KEY`, id). The same ID always gives the same hash, so you can follow one patient or device through the logs and across services.

- **Set `LOG_HASH_KEY`** (at least 32 characters) to the **same value in every service**, so hashes match. If it isn't set, each process uses a random key and logs a warning once. Logs stay redacted, but hashes won't match across services or restarts.
- **Local development:** `infra/init-env.sh` writes a `LOG_HASH_KEY` into `infra/.env` when it *creates* that file. If your `infra/.env` already existed, add a line yourself (any 32+ random characters). The services don't read `infra/.env` themselves, so export it when running one on the host: `set -a; . infra/.env; set +a; go run ./cmd/ingest`.
- **The key reverses the hashes.** Simulator and hospital IDs are enumerable (`sim-pat-00001` ... `sim-pat-99999`), so anyone holding the key can hash every candidate and turn every hash in the logs back into an ID in well under a second. Pseudonymisation only helps if people who can read the logs can't read the services' environment. Store the key as a secret, separately from log access.
- **To find a known ID in the logs**, compute its hash with the same key:

  ```sh
  echo "h:$(printf %s "$ID" | openssl dgst -sha256 -hmac "$LOG_HASH_KEY" -r | cut -c1-16)"
  ```

  This puts the key in `openssl`'s command line while it runs, where other users on a shared machine can see it in `ps`. Only run it on a machine you don't share.

## Rules for code

1. **Never put PHI or secrets in the message text or in error strings.** Keep error text generic (`errInvalidFrame`) and add context as attributes where you log it. Don't log the raw error from decoding untrusted input at `info` or above; log a fixed reason instead.
2. **Use the standard keys** above for sensitive values (`patient_id`, `spo2_percent`, ...). Never log a vital or an ID under a generic key like `value`, `v` or `id`, unless it's inside a `patient` or `device` group.
3. **Log Protobuf messages, scalars or chosen fields, not raw requests, headers, bodies or structs.** Those are redacted to `[REDACTED <type>]`, so logging them gains nothing.
4. **A domain type carrying PHI should implement `slog.LogValuer`** and return a group whose member keys are themselves standard keys (e.g. `patient_id`, `heart_rate_bpm`) or are inside a `patient` group. Add a test showing its sensitive values don't reach the output.
5. If you add a new kind of sensitive data, add its key to `internal/logging/redact.go` and a case to `logging_test.go`.
6. **Keep secret words out of keys for values that aren't secret.** A key containing `token`, `auth`, `session` or another secret word is redacted whatever its value, so a count under `tokens_removed` logs as `[REDACTED]` (#60): name it for what it counts, such as `registrations_removed`. The reverse doesn't hold: never log a token or other secret under any key, since a harmless-looking key isn't redacted.

## Log level

`LOG_LEVEL` accepts `debug`, `info`, `warn` and `error`, and defaults to `info`. The service images set `LOG_LEVEL=info` explicitly. Redaction applies at every level, but use `debug` for local troubleshooting only, since it logs far more detail than production needs.

Each service also installs its logger as slog's default, so `slog.Info(...)` goes through the same redaction. Output from the standard `log` package (which many libraries use) also reaches the JSON logger, but only as message text, which the logger can't redact: it applies only the [rules for code](#rules-for-code) above.
