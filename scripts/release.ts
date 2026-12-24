/**
 * Publishes the packed packages to npm, in dependency order. A version that
 * is already on npm is skipped, so the script is safe to run on every push to
 * `main`: it publishes only after `changeset version` bumps the versions. A new package
 * waits at 0.0.0 for that too: the versions it depends on may not have what it needs.
 *
 * It publishes the tarballs of `pack:local`, never the package directories,
 * whose `package.json` still has `catalog:` ranges and `exports` pointing at
 * `src`. `--dry-run` is passed through to `npm publish`.
 */
import { $ } from "bun";
import { join, resolve } from "node:path";
import { packages } from "./packages.ts";

const root = resolve(import.meta.dir, "..");
const packs = join(root, ".packs");
const dryRun = process.argv.includes("--dry-run");
// Provenance needs the OIDC token that GitHub Actions provides.
const provenance = process.env.GITHUB_ACTIONS === "true" ? ["--provenance"] : [];

await $`bun run pack:local`.cwd(root);

for (const pkg of packages) {
  const tarball = join(packs, pkg.file);
  const manifest = JSON.parse(await $`tar -xzOf ${tarball} package/package.json`.text());
  const spec = `${manifest.name}@${manifest.version}`;
  if (manifest.version === "0.0.0") {
    console.log(`${spec} waits for its first version, skipping`);
    continue;
  }
  if (await isPublished(spec)) {
    console.log(`${spec} is already on npm, skipping`);
    continue;
  }
  const flags = dryRun ? ["--dry-run"] : [];
  await $`npm publish ${tarball} --access public --tag latest ${provenance} ${flags}`.cwd(root);
  console.log(`${spec} ${dryRun ? "would be published" : "published"}`);
}

async function isPublished(spec: string) {
  const result = await $`npm view ${spec} version --json`.cwd(root).quiet().nothrow();
  if (result.exitCode === 0) return result.stdout.toString().trim() !== "";
  // npm answers E404 both for an unknown package and for an unknown version.
  if (result.stdout.toString().includes('"E404"')) return false;
  throw new Error(`npm view ${spec} failed:\n${result.stderr.toString()}`);
}
