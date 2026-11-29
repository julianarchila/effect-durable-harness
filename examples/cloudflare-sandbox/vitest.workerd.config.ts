import { defineConfig } from "vitest/config";

/** The sandbox on local workerd with Docker: the Session object, its container and the fake model, over HTTP. */
export default defineConfig({
  test: {
    include: ["test/*.test.ts"],
    fileParallelism: false,
    // alchemy/Test registers its sidecar cleanup after yours and expects hooks in registration order.
    sequence: { hooks: "list" },
    testTimeout: 180_000,
    hookTimeout: 600_000,
  },
});
