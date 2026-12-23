// The Python client the sandbox gets, run by the machine's `python3` against an HTTP server that plays the bridge.
// @effect-diagnostics nodeBuiltinImport:off
import { execFile } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as ProgramTools from "../src/ProgramTools.ts";

interface Reply {
  /** `undefined` cuts the connection with no answer. */
  readonly status: number | undefined;
  readonly body?: string;
}

/** Runs one tool call of the client against `replies`, in order; answers what it printed and the paths it asked. */
const callWith = (replies: ReadonlyArray<Reply>) =>
  Effect.gen(function* () {
    const paths: Array<string> = [];
    const server = createServer((request, response) => {
      const reply = replies[paths.length];
      paths.push(request.url ?? "");
      if (reply?.status === undefined) return void request.socket.destroy();
      response.writeHead(reply.status).end(reply.body);
    });
    yield* Effect.callback<void>((resume) => {
      server.listen(0, "127.0.0.1", () => resume(Effect.void));
    });
    yield* Effect.addFinalizer(() => Effect.sync(() => server.close()));
    const directory = mkdtempSync(join(tmpdir(), "harness-tools-"));
    yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(directory, { recursive: true })));
    const module = ProgramTools.sdkFiles(ProgramTools.tools([])).find((file) =>
      file.path.endsWith("harness_tools.py"),
    );
    writeFileSync(join(directory, "harness_tools.py"), module!.content);
    const program = `import time
time.sleep = lambda seconds: None
from harness_tools import ToolError, call
try:
    print("ok", call("t", {}))
except ToolError as e:
    print("error", e)`;
    // SAFETY: a listening TCP server has an `AddressInfo`.
    const { port } = server.address() as AddressInfo;
    const output = yield* Effect.callback<string>((resume) => {
      execFile(
        "python3",
        ["-c", program],
        {
          cwd: directory,
          env: {
            ...process.env,
            HARNESS_BRIDGE: `http://127.0.0.1:${port}`,
            HARNESS_TOKEN: "token",
            HARNESS_RUN_DIR: directory,
          },
        },
        (_error, stdout, stderr) => resume(Effect.succeed(`${stdout}${stderr}`.trim())),
      );
    });
    return { output, paths };
  }).pipe(Effect.scoped);

describe("the Python client", () => {
  it.live("repeats a call no bridge answered, under the same key", () =>
    Effect.gen(function* () {
      const { output, paths } = yield* callWith([
        { status: 500 },
        { status: 404, body: "error code: 1042" },
        { status: undefined },
        { status: 504, body: '{"_tag":"BridgeTimedOut","message":"slow"}' },
        { status: 200, body: '{"ok":42}' },
      ]);
      assert.strictEqual(output, "ok 42");
      assert.deepStrictEqual(paths, ["/c1", "/c1", "/c1", "/c1", "/c1"]);
    }),
  );

  it.live("raises the bridge's own refusal at once", () =>
    Effect.gen(function* () {
      const { output, paths } = yield* callWith([
        { status: 422, body: '{"_tag":"BridgeToolFailed","message":"No page 1"}' },
      ]);
      assert.strictEqual(output, "error No page 1");
      assert.strictEqual(paths.length, 1);
    }),
  );
});
