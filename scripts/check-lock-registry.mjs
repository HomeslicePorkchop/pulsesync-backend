// Fails if gen/ts/package-lock.json could install anything other than the
// packages it names, from the public npm registry (#16). `npm ci` checks each
// tarball against its integrity hash, but the hash comes from the same
// lockfile, so a change could point a package at another host, or at another
// package's tarball on the registry, and npm would install it under the
// trusted name. So every package must resolve to exactly its own registry
// tarball, with a sha512 hash, named only by where it's installed: an entry's
// own "name" field (npm's record of an alias) would let it pick any tarball,
// so aliases aren't allowed. Two other files would change what's installed
// without touching the lockfile, so there mustn't be either: a .npmrc could
// redirect or weaken fetches, and an npm-shrinkwrap.json takes priority over
// package-lock.json. Run by `make proto-ts-check` before `npm ci`.
import { access, readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const registry = "https://registry.npmjs.org/";
// npm's rules for a (possibly scoped) package name, with the capitals some
// old packages have (JSONStream), and a published version (npm never
// publishes build metadata).
const validName = /^(?:@[A-Za-z0-9-~][A-Za-z0-9-._~]*\/)?[A-Za-z0-9-~][A-Za-z0-9-._~]*$/;
const semver = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?$/;
const dir = new URL("../gen/ts/", import.meta.url);
const lock = JSON.parse(await readFile(fileURLToPath(new URL("package-lock.json", dir)), "utf8"));

const bad = [];
for (const file of [".npmrc", "npm-shrinkwrap.json"]) {
  if (await access(fileURLToPath(new URL(file, dir))).then(() => true, () => false)) {
    bad.push(`${file}: gen/ts must not have one; packages come from package-lock.json, and npm's settings from the Makefile`);
  }
}
// Lockfile v2 and v3 list every package under "packages"; an older or
// unexpected format would otherwise pass with nothing checked.
if (typeof lock.packages !== "object" || lock.packages === null) {
  console.error('gen/ts/package-lock.json has no "packages"; regenerate it with npm 7 or later');
  process.exit(1);
}
let checked = 0;
for (const [key, entry] of Object.entries(lock.packages)) {
  // The root package has no tarball.
  if (key === "") continue;
  checked++;
  if (entry.link) {
    bad.push(`${key}: linked packages aren't allowed`);
    continue;
  }
  // The key is node_modules/<name>, nested as node_modules/<a>/node_modules/<name>
  // for a dependency's own copy, and nothing else (no "..", which npm would
  // follow out of node_modules). npm installs the tarball at the key whatever
  // it contains, so the name comes from there.
  const parts = key.split("node_modules/");
  const name = parts.at(-1);
  if (parts[0] !== "" || parts.length < 2 || !parts.slice(1, -1).every((p) => p.endsWith("/") && validName.test(p.slice(0, -1)))) {
    bad.push(`${key}: packages must be at node_modules/<name>, nested only in other packages`);
    continue;
  }
  if (entry.name !== undefined && entry.name !== name) {
    bad.push(`${key}: aliases aren't allowed (installs ${entry.name})`);
    continue;
  }
  // Both go into the URL, so neither may carry path segments or encodings.
  if (!validName.test(name) || typeof entry.version !== "string" || !semver.test(entry.version)) {
    bad.push(`${key}: not a plain package name and version (${entry.version})`);
    continue;
  }
  const want = `${registry}${name}/-/${name.split("/").pop()}-${entry.version}.tgz`;
  if (entry.resolved !== want) {
    bad.push(`${key}: resolved ${entry.resolved ?? "nowhere"}, want ${want}`);
  } else if (!/^sha512-/.test(entry.integrity ?? "")) {
    bad.push(`${key}: integrity must be a sha512 hash`);
  }
}
if (bad.length > 0) {
  console.error(`gen/ts must install each package from its own tarball on ${registry}:`);
  for (const b of bad) console.error(`  ${b}`);
  process.exit(1);
}
console.log(`gen/ts/package-lock.json: ${checked} package${checked === 1 ? "" : "s"}, each its own tarball on ${registry}`);
