/**
 * The packages published to npm, in dependency order. The tarball name drops
 * the scope so `file:` paths stay short.
 */
export const packages = [
  { directory: "packages/delta", file: "effect-durable-harness-delta.tgz" },
  { directory: "packages/durable", file: "effect-durable-harness-core.tgz" },
  { directory: "packages/opencode", file: "effect-durable-harness-opencode.tgz" },
  { directory: "packages/host", file: "effect-durable-harness-host.tgz" },
  { directory: "packages/cloudflare", file: "effect-durable-harness-cloudflare.tgz" },
  { directory: "packages/sandbox", file: "effect-durable-harness-sandbox.tgz" },
  {
    directory: "packages/sandbox-cloudflare",
    file: "effect-durable-harness-sandbox-cloudflare.tgz",
  },
] as const;
