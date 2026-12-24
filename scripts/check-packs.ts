/**
 * Installs the tarballs of `pack:local` in a new project outside the
 * repository, as a consumer would, and checks that they compile and load.
 *
 * The project has no `overrides`, so the peer ranges of the tarballs are
 * resolved by npm alone. It compiles with TypeScript 5.9 and 7, imports the
 * Node-compatible entry points, and checks that `internal/*` is not exported.
 * `cloudflare` is compiled but not imported, because it needs workerd.
 */
import { $ } from "bun";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { packages } from "./packages.ts";

const root = resolve(import.meta.dir, "..");
const catalog: Record<string, string> = (await Bun.file(join(root, "package.json")).json())
  .workspaces.catalog;

await $`bun run pack:local`.cwd(root);

const project = await mkdtemp(join(tmpdir(), "effect-durable-harness-check-packs-"));
try {
  const tarballs = await Promise.all(
    packages.map(async (pkg) => {
      const tarball = join(root, ".packs", pkg.file);
      const manifest = JSON.parse(await $`tar -xzOf ${tarball} package/package.json`.text());
      return [manifest.name, `file:${tarball}`] as const;
    }),
  );
  const peers = ["effect", "alchemy", "@alchemy.run/cloudflare", "@effect/sql-sqlite-do"];
  await Bun.write(
    join(project, "package.json"),
    JSON.stringify(
      {
        name: "check-packs",
        private: true,
        type: "module",
        dependencies: {
          ...Object.fromEntries(tarballs),
          ...Object.fromEntries(peers.map((name) => [name, catalog[name]])),
          // The optional peer of `@effect-durable-harness/host/react`.
          react: catalog.react,
          "@types/react": catalog["@types/react"],
          typescript5: "npm:typescript@~5.9.3",
          typescript7: `npm:typescript@${catalog.typescript}`,
        },
      },
      null,
      2,
    ),
  );
  await Bun.write(
    join(project, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "NodeNext",
        moduleResolution: "NodeNext",
        target: "ES2022",
        strict: true,
        noEmit: true,
        // The declarations of alchemy have errors of their own.
        skipLibCheck: true,
      },
      files: ["index.ts"],
    }),
  );
  await Bun.write(
    join(project, "index.ts"),
    `import * as Delta from "@effect-durable-harness/delta";
import * as Core from "@effect-durable-harness/core";
import * as Agent from "@effect-durable-harness/core/Agent";
import * as Host from "@effect-durable-harness/host";
import * as HostReact from "@effect-durable-harness/host/react";
import * as Cloudflare from "@effect-durable-harness/cloudflare";
import * as OpencodeModels from "@effect-durable-harness/opencode/OpencodeModels";
import * as SandboxTools from "@effect-durable-harness/sandbox/SandboxTools";
import * as CloudflareSandbox from "@effect-durable-harness/cloudflare/CloudflareSandbox";
import * as Files from "@effect-durable-harness/files/Files";
import * as FileHttp from "@effect-durable-harness/files/FileHttp";
import * as R2FileStore from "@effect-durable-harness/cloudflare/R2FileStore";

export const modules = [Delta, Core, Agent, Host, HostReact, Cloudflare, OpencodeModels, SandboxTools, CloudflareSandbox, Files, FileHttp, R2FileStore];
`,
  );
  await Bun.write(
    join(project, "load.mjs"),
    `const entries = [
  "@effect-durable-harness/delta",
  "@effect-durable-harness/core",
  "@effect-durable-harness/core/Agent",
  "@effect-durable-harness/host",
  "@effect-durable-harness/opencode/OpencodeModels",
  "@effect-durable-harness/sandbox/SandboxTools",
  "@effect-durable-harness/sandbox/testing/MemorySandbox",
  "@effect-durable-harness/sandbox/SandboxFiles",
  "@effect-durable-harness/files/Files",
  "@effect-durable-harness/files/FileStore",
  "@effect-durable-harness/files/FileHttp",
  "@effect-durable-harness/files/FileClient",
  "@effect-durable-harness/files/testing/FileStoreConformance",
];
for (const entry of entries) {
  const module = await import(entry);
  if (Object.keys(module).length === 0) throw new Error(entry + " has no exports");
  console.log("imported " + entry);
}
try {
  await import("@effect-durable-harness/core/internal/agent");
  throw new Error("@effect-durable-harness/core/internal/agent is exported");
} catch (error) {
  if (error.code !== "ERR_PACKAGE_PATH_NOT_EXPORTED") throw error;
  console.log("@effect-durable-harness/core/internal/agent is not exported");
}
`,
  );

  await $`npm install --no-audit --no-fund`.cwd(project);
  for (const compiler of ["typescript5", "typescript7"]) {
    const version = (await Bun.file(join(project, "node_modules", compiler, "package.json")).json())
      .version;
    await $`node ${join("node_modules", compiler, "bin", "tsc")} -p tsconfig.json`.cwd(project);
    console.log(`compiled with TypeScript ${version}`);
  }
  await $`node load.mjs`.cwd(project);
} finally {
  await rm(project, { recursive: true, force: true });
}
