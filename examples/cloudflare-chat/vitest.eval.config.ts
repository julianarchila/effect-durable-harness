import { defineConfig } from "vitest/config";

/** The evaluation: a real model on local workerd with Docker. Opt-in: `doppler run -- bun run eval`. */
export default defineConfig({
  test: {
    include: ["eval/*.eval.ts"],
    fileParallelism: false,
    sequence: { hooks: "list" },
    testTimeout: 900_000,
    hookTimeout: 600_000,
  },
});
