// The Python client the sandbox gets, run by the machine's `python3` against an HTTP server that plays the bridge.
// @effect-diagnostics nodeBuiltinImport:off
import { execFile } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Schema from "effect/Schema";
import * as ProgramTools from "../src/internal/programTools.ts";

interface Reply {
  /** `undefined` cuts the connection with no answer. */
  readonly status: number | undefined;
  readonly body?: string;
}

/** A name Python cannot spell as an attribute, and a parameter that is a keyword. */
const GetIssue = AgentTool.make("get-issue", {
  description: "Reads an issue.",
  parameters: Schema.Struct({ from: Schema.String }),
  execute: () => Effect.succeed(AgentTool.text("")),
});

/** Runs `python` with the client against `replies`, in order; answers what it printed, and the paths and bodies it sent. */
const runWith = (replies: ReadonlyArray<Reply>, python = `call("t", {})`) =>
  Effect.gen(function* () {
    const paths: Array<string> = [];
    const bodies: Array<string> = [];
    const server = createServer((request, response) => {
      const reply = replies[paths.length];
      const chunks: Array<Buffer> = [];
      paths.push(request.url ?? "");
      if (reply?.status === undefined) return void request.socket.destroy();
      const { status } = reply;
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        bodies.push(Buffer.concat(chunks).toString());
        response.writeHead(status).end(reply.body);
      });
    });
    yield* Effect.callback<void>((resume) => {
      server.listen(0, "127.0.0.1", () => resume(Effect.void));
    });
    yield* Effect.addFinalizer(() => Effect.sync(() => server.close()));
    const directory = mkdtempSync(join(tmpdir(), "harness-tools-"));
    yield* Effect.addFinalizer(() => Effect.sync(() => rmSync(directory, { recursive: true })));
    for (const file of ProgramTools.tools([GetIssue]).files) {
      writeFileSync(join(directory, basename(file.path)), file.content, { mode: 0o755 });
    }
    const program = `import time
time.sleep = lambda seconds: None
from harness_tools import ToolError, call, tools
try:
    print("ok", ${python})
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
    return { output, paths, bodies };
  }).pipe(Effect.scoped);

describe("the Python client", () => {
  it.live("repeats a call no bridge answered, under the same key", () =>
    Effect.gen(function* () {
      const { output, paths } = yield* runWith([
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

  it.live("waits for a tool that takes long, however many times the bridge has no result yet", () =>
    Effect.gen(function* () {
      const waiting = { status: 504, body: '{"_tag":"BridgeTimedOut","message":"slow"}' };
      const { output, paths } = yield* runWith([
        ...Array.from({ length: 20 }, () => waiting),
        { status: 200, body: '{"ok":"approved"}' },
      ]);
      assert.strictEqual(output, "ok approved");
      assert.strictEqual(paths.length, 21);
      const silent = yield* runWith(Array.from({ length: 20 }, () => ({ status: 504 })));
      assert.strictEqual(silent.output, "error t: the harness did not answer");
      assert.strictEqual(silent.paths.length, 8);
    }),
  );

  it.live("raises the bridge's own refusal at once", () =>
    Effect.gen(function* () {
      const { output, paths } = yield* runWith(
        [{ status: 422, body: '{"_tag":"BridgeToolFailed","message":"No page 1"}' }],
        `tools["get-issue"]({"from": "ana"})`,
      );
      assert.strictEqual(output, "error No page 1");
      assert.strictEqual(paths.length, 1);
    }),
  );

  it.live("takes any tool and argument name, and sends a null as it is", () =>
    Effect.gen(function* () {
      const ok = { status: 200, body: '{"ok":1}' };
      const { output, bodies } = yield* runWith(
        [ok, ok, ok],
        `[tools["get-issue"]({"from": "ana"}), tools.save(text="a", tag=None), tools.save(args=1, name="b")]`,
      );
      assert.strictEqual(output, "ok [1, 1, 1]");
      assert.deepStrictEqual(
        bodies.map((body) => JSON.parse(body)),
        [
          { _tag: "Call", tool: "get-issue", args: { from: "ana" } },
          { _tag: "Call", tool: "save", args: { text: "a", tag: null } },
          { _tag: "Call", tool: "save", args: { args: 1, name: "b" } },
        ],
      );
    }),
  );

  it.live("answers wrong arguments with the signature, and a wrong name with the tools", () =>
    Effect.gen(function* () {
      const signature = `Signature: tools["get-issue"]({"from": str}) -> str\n    Reads an issue.`;
      const invalid = yield* runWith(
        [{ status: 400, body: '{"_tag":"BridgeInvalid","message":"  - from: Missing key"}' }],
        `tools["get-issue"]()`,
      );
      assert.strictEqual(invalid.output, `error   - from: Missing key\n${signature}`);
      const positional = yield* runWith([], `tools["get-issue"]("ana")`);
      assert.strictEqual(positional.output, `error get-issue: name the arguments.\n${signature}`);
      const unknown = yield* runWith(
        [{ status: 422, body: '{"_tag":"BridgeToolFailed","message":"No tool get_issue"}' }],
        `tools.get_issue(id=1)`,
      );
      assert.strictEqual(unknown.output, "error No tool get_issue\nThe tools are: get-issue");
    }),
  );

  it.live("call-tool calls a tool from the shell, and lists them", () =>
    Effect.gen(function* () {
      const { output } = yield* runWith(
        [{ status: 200, body: '{"ok":{"a":1}}' }],
        `[__import__("subprocess").getoutput("./call-tool " + args) for args in ("t '{}'", "--list", "t nope")]`,
      );
      assert.include(output, `'{"a": 1}'`);
      assert.include(output, `tools["get-issue"]`);
      assert.include(output, "The arguments are not JSON");
    }),
  );
});
