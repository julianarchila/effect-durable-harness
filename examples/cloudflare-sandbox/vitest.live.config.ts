import { defineConfig } from "vitest/config";

/** The live runs: a real model on local workerd with Docker. Opt-in: `doppler run -- bun run test:live`. */
export default defineConfig({
  test: {
    include: ["test/live/*.test.ts"],
    fileParallelism: false,
    sequence: { hooks: "list" },
    testTimeout: 600_000,
    hookTimeout: 600_000,
  },
});
