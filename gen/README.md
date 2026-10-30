# gen

Code generated from `schemas/` by `make proto`. **Don't edit the generated code by hand**: CI fails if `gen/go`, `gen/ts/src`, `gen/dart/lib/src` or `gen/python/src` doesn't match a fresh generation.

The package manifests (`gen/ts/package.json`, `gen/dart/pubspec.yaml`, `gen/dart/lib/pulsesync_schemas.dart`, `gen/python/pyproject.toml`) and this README are hand-written. CI doesn't check them, so review changes to them like any other code.

| Language | Path | Package | Used by |
| --- | --- | --- | --- |
| Go | `gen/go` | `github.com/HomeslicePorkchop/pulsesync-backend/gen/go/pulsesync/v1` | backend services |
| TypeScript | `gen/ts` | `@pulsesync/schemas` | pulsesync-dashboard |
| Dart | `gen/dart` | `pulsesync_schemas` | pulsesync-mobile |
| Python | `gen/python` | `pulsesync-schemas` | pulsesync-sim-bench |

All consumers need read access to this private repo. Pin a commit or tag (not a branch), so a schema change only reaches a consumer when it upgrades.

## Dart (pulsesync-mobile)

```yaml
# pubspec.yaml
dependencies:
  pulsesync_schemas:
    git:
      url: git@github.com:HomeslicePorkchop/pulsesync-backend.git
      path: gen/dart
      ref: <commit or tag>
```

```dart
import 'package:pulsesync_schemas/pulsesync_schemas.dart';
```

## Python (pulsesync-sim-bench)

```sh
pip install "pulsesync-schemas @ git+ssh://git@github.com/HomeslicePorkchop/pulsesync-backend.git@<commit or tag>#subdirectory=gen/python"
```

```python
from pulsesync.v1 import telemetry_pb2
```

## TypeScript (pulsesync-dashboard)

npm can't install a package from a subdirectory of a git repo, so copy `gen/ts` into the dashboard (for example as a git submodule, or with a script that checks out a pinned commit), then depend on it with a `file:` path:

```json
"dependencies": { "@pulsesync/schemas": "file:vendor/pulsesync-schemas" }
```

```ts
import { TelemetryFrameSchema } from "@pulsesync/schemas/pulsesync/v1/telemetry_pb";
```

The package uses `exports` subpaths, so the dashboard's `tsconfig.json` needs `"moduleResolution"` set to `"bundler"` (the Vite default), `"node16"` or `"nodenext"`. With `"node10"` the imports fail with TS2307.
