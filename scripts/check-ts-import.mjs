// Imports every generated TypeScript module in gen/ts with plain Node (no
// bundler), so imports Node's ESM loader can't resolve fail the check (#37).
// Each module is imported by file and through the package's own name, so a
// broken `exports` map in gen/ts/package.json fails too. Run with
// `make proto-ts-check`, which installs gen/ts's dependencies first.
import { readdir } from "node:fs/promises";
import { createRequire } from "node:module";
import { join, resolve, sep } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const pkg = resolve(fileURLToPath(new URL("../gen/ts", import.meta.url)));
const root = join(pkg, "src");
// Resolves the package's own name through its exports map, as if from inside
// gen/ts (a package can import itself by name).
const self = createRequire(join(pkg, "package.json"));
const files = (await readdir(root, { recursive: true }))
  .filter((f) => f.endsWith("_pb.js"))
  .sort();
if (files.length === 0) {
  console.error(`no generated modules under ${root}`);
  process.exit(1);
}

let failed = 0;
for (const f of files) {
  // pulsesync/v1/live_pb.js is exported as @pulsesync/schemas/pulsesync/v1/live_pb.
  const specifier = `@pulsesync/schemas/${f.split(sep).join("/").replace(/\.js$/, "")}`;
  for (const [name, target] of [
    [f, () => pathToFileURL(join(root, f)).href],
    [specifier, () => pathToFileURL(self.resolve(specifier)).href],
  ]) {
    try {
      await import(target());
    } catch (err) {
      console.error(`${name}: ${err.code ?? err.name}: ${err.message}`);
      failed++;
    }
  }
}
if (failed > 0) {
  console.error(`${failed} imports of ${files.length} generated modules failed in plain Node`);
  process.exit(1);
}
console.log(`all ${files.length} generated modules import with plain Node, by file and by package name`);
