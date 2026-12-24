// What every `Handle` guarantees, run against the memory sandbox and against `Posix.handle` on this machine's `sh`; then
// what only the scripts of `Posix` can get wrong.
// @effect-diagnostics nodeBuiltinImport:off
import { spawn as spawnChild } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { assert, describe, it } from "@effect/vitest";
import { TaskId } from "@effect-durable-harness/core/Ids";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Scope from "effect/Scope";
import * as Memory from "../src/Memory.ts";
import * as Posix from "../src/Posix.ts";
import { SandboxProvider, type Handle, type SpawnOptions } from "../src/SandboxProvider.ts";
import { waitFor } from "./support.ts";

let ids = 0;
/** Ids share a directory of this machine across runs, so they carry the process. */
const nextId = () => `test_${process.pid}_${ids++}`;

const command = (id: string, line: string, more: Partial<SpawnOptions> = {}): SpawnOptions => ({
  id,
  command: line,
  // Nobody listens: the exit report retries in the background, as with a host that is down.
  bridge: { url: "http://127.0.0.1:9", token: "token", taskId: TaskId.make(1) },
  ...more,
});

const exited = (handle: Handle, id: string) =>
  waitFor(Effect.map(handle.status(id), (status) => status._tag === "Exited"));

const LINES = 2_000;

const contract = (name: string, make: Effect.Effect<Handle, never, Scope.Scope>) =>
  describe(name, () => {
    it.live("writes a file whole and reads it back; a missing one is none", () =>
      Effect.gen(function* () {
        const handle = yield* make;
        const path = `/tmp/harness/test/${nextId()} it's/file`;
        yield* handle.writeFile(path, new Uint8Array([0, 255, 10]));
        const read = yield* handle.readFile(path);
        assert.deepStrictEqual(Option.getOrUndefined(read), new Uint8Array([0, 255, 10]));
        assert.isTrue(Option.isNone(yield* handle.readFile(`${path}.missing`)));
      }),
    );

    it.live("runs a process and keeps its output and exit code", () =>
      Effect.gen(function* () {
        const handle = yield* make;
        const id = nextId();
        assert.deepStrictEqual(yield* handle.status(id), { _tag: "Missing" });
        yield* handle.spawn(command(id, "echo hello; exit 3"));
        yield* exited(handle, id);
        assert.deepStrictEqual(yield* handle.status(id), { _tag: "Exited", exitCode: 3 });
        assert.deepStrictEqual(yield* handle.output(id, 100), {
          text: "hello\n",
          skipped: undefined,
        });
      }),
    );

    it.live("starts an id once, however many times it is asked to", () =>
      Effect.gen(function* () {
        const handle = yield* make;
        const id = nextId();
        const spawn = handle.spawn(command(id, "echo hello; exit 3"));
        yield* Effect.all(
          Array.from({ length: 8 }, () => spawn),
          { concurrency: "unbounded" },
        );
        yield* exited(handle, id);
        yield* spawn;
        assert.strictEqual((yield* handle.output(id, 100)).text, "hello\n");
      }),
    );

    it.live("ends a running process", () =>
      Effect.gen(function* () {
        const handle = yield* make;
        const id = nextId();
        yield* handle.spawn(command(id, "sleep 300"));
        assert.strictEqual((yield* handle.status(id))._tag, "Running");
        yield* handle.kill(id);
        yield* exited(handle, id);
      }),
    );

    it.live("keeps an id killed before it started from ever starting", () =>
      Effect.gen(function* () {
        const handle = yield* make;
        const id = nextId();
        yield* handle.kill(id);
        yield* handle.spawn(command(id, "echo hello; exit 3"));
        assert.deepStrictEqual(yield* handle.status(id), { _tag: "Exited", exitCode: -1 });
        assert.strictEqual((yield* handle.output(id, 100)).text, "");
      }),
    );

    it.live("keeps the end of a long output, and says what it left out", () =>
      Effect.gen(function* () {
        const handle = yield* make;
        const id = nextId();
        yield* handle.spawn(command(id, `seq 1 ${LINES}`));
        yield* exited(handle, id);
        const whole = Array.from({ length: LINES }, (_, index) => `${index + 1}\n`).join("");
        assert.deepStrictEqual(yield* handle.output(id, 10), {
          text: whole.slice(-10),
          skipped: { bytes: whole.length - 10, newlines: LINES - 2, endsWithNewline: true },
        });
      }),
    );
  });

/** The contract's commands, for the memory sandbox. */
const interpreter: Memory.Interpreter = ({ command: line, print }) => {
  if (line === "sleep 300") return Effect.never;
  if (line === "echo hello; exit 3") return Effect.as(print("hello\n"), 3);
  const seq = Array.from({ length: LINES }, (_, index) => `${index + 1}\n`);
  return Effect.as(print(seq.join("")), 0);
};

const memory = Effect.gen(function* () {
  const sandboxes = yield* Memory.make(interpreter);
  const provider = Context.get(yield* Layer.build(sandboxes.layer), SandboxProvider);
  return yield* Effect.flatMap(provider.ensure("session"), provider.connect);
}).pipe(Effect.orDie);

/** Runs programs on this machine, from an empty directory, as a container's `exec` would. */
const local = (environment: Readonly<Record<string, string>> = {}) =>
  Effect.gen(function* () {
    const directory = yield* Effect.acquireRelease(
      Effect.sync(() => mkdtempSync(join(tmpdir(), "sandbox-"))),
      (path) => Effect.sync(() => rmSync(path, { recursive: true, force: true })),
    );
    const exec: Posix.Exec = ([program = "", ...args], { cwd, stdin }) =>
      Effect.callback((resume) => {
        const child = spawnChild(program === "sh" ? "/bin/sh" : program, args, {
          cwd: cwd ?? directory,
          env: { ...process.env, ...environment },
        });
        const stdout: Array<Buffer> = [];
        const stderr: Array<Buffer> = [];
        child.stdout.on("data", (chunk: Buffer) => stdout.push(chunk));
        child.stderr.on("data", (chunk: Buffer) => stderr.push(chunk));
        // A program may end without reading its input.
        child.stdin.on("error", () => {});
        child.stdin.end(stdin ?? "");
        child.on("close", (exitCode) =>
          resume(
            Effect.succeed({
              exitCode: exitCode ?? -1,
              stdout: new Uint8Array(Buffer.concat(stdout)),
              stderr: new Uint8Array(Buffer.concat(stderr)),
            }),
          ),
        );
      });
    return { ...Posix.handle({ provider: "local", id: directory }, exec), run: exec };
  });

contract("the memory sandbox", memory);
contract("a machine with a shell", local());

describe("Posix", () => {
  it.live("adds search paths before the image's own, and runs in its directory by default", () =>
    Effect.gen(function* () {
      const handle = yield* local({ PATH: `/image/bin:${process.env["PATH"]}`, PYTHONPATH: "" });
      const id = nextId();
      const searchPaths = { PATH: "/tools", PYTHONPATH: "/tools" };
      yield* handle.spawn(
        command(id, `echo "\${PATH%%:/usr*}"; echo "$PYTHONPATH"; pwd`, { searchPaths }),
      );
      yield* exited(handle, id);
      const [path, pythonPath, cwd] = (yield* handle.output(id, 10_000)).text.split("\n");
      assert.match(path!, /^\/tools:\/image\/bin/u);
      assert.strictEqual(pythonPath, "/tools");
      assert.strictEqual(cwd, handle.ref.id);
    }),
  );

  it.live("says when the directory does not exist, and when the image lacks a program", () =>
    Effect.gen(function* () {
      const id = nextId();
      const handle = yield* local();
      yield* handle.spawn(command(id, "pwd", { cwd: "/no/such" }));
      yield* exited(handle, id);
      assert.deepStrictEqual(yield* handle.status(id), { _tag: "Exited", exitCode: 1 });
      assert.include((yield* handle.output(id, 100)).text, "/no/such does not exist");

      // `sh` itself is found, and nothing it needs.
      const bare = yield* local({ PATH: "/no/such" });
      const error = yield* Effect.flip(bare.spawn(command(nextId(), "true")));
      assert.strictEqual(error.reason._tag, "Refused");
      assert.strictEqual(error.message, "Cannot start the command: the image has no python3");
    }),
  );

  it.live("starts a command whose first spawn was cut off before its process", () =>
    Effect.gen(function* () {
      const handle = yield* local();
      const id = nextId();
      yield* handle.exec(`mkdir -p /tmp/harness/runs/${id}`);
      yield* handle.spawn(command(id, "echo hello"));
      yield* exited(handle, id);
      assert.strictEqual((yield* handle.output(id, 100)).text, "hello\n");
    }),
  );

  it.live("runs a command once, however many spawns race", () =>
    Effect.gen(function* () {
      const handle = yield* local();
      const id = nextId();
      const spawn = handle.spawn(command(id, `echo ran >> ${id}; sleep 0.2`));
      yield* Effect.all(
        Array.from({ length: 8 }, () => spawn),
        { concurrency: "unbounded" },
      );
      yield* exited(handle, id);
      // A second process would have started by now.
      yield* Effect.sleep("500 millis");
      assert.strictEqual((yield* handle.exec(`cat ${id}`)).stdout, "ran\n");
    }),
  );

  it.live("uses no input that was cut off", () =>
    Effect.gen(function* () {
      const whole = yield* local();
      const cut = Posix.handle(whole.ref, (argv, options) =>
        whole.run(argv, { ...options, stdin: options.stdin?.slice(0, -4) }),
      );
      const id = nextId();
      const spawned = yield* Effect.flip(cut.spawn(command(id, "echo hello > ran")));
      assert.strictEqual(spawned.message, "Cannot start the command: the command was cut off");
      const written = yield* Effect.flip(cut.writeFile("ran", "content"));
      assert.strictEqual(written.message, "Cannot write ran: the content was cut off");
      assert.isTrue(Option.isNone(yield* whole.readFile("ran")));
      // The rerun, whole.
      yield* whole.spawn(command(id, "echo hello"));
      yield* exited(whole, id);
      assert.strictEqual((yield* whole.output(id, 100)).text, "hello\n");
    }),
  );

  it.live("ends what the command started too", () =>
    Effect.gen(function* () {
      const handle = yield* local();
      const id = nextId();
      yield* handle.spawn(command(id, "sleep 300 & echo $!; wait"));
      yield* waitFor(Effect.map(handle.output(id, 100), ({ text }) => text.endsWith("\n")));
      const pid = (yield* handle.output(id, 100)).text.trim();
      yield* handle.kill(id);
      yield* waitFor(
        Effect.map(handle.exec(`kill -0 ${pid} 2>/dev/null`), ({ exitCode }) => exitCode !== 0),
      );
    }),
  );

  it.live("does not cut a character in half", () =>
    Effect.gen(function* () {
      const handle = yield* local();
      const id = nextId();
      yield* handle.spawn(command(id, "printf 'aé€'"));
      yield* exited(handle, id);
      assert.deepStrictEqual(yield* handle.output(id, 4), {
        text: "€",
        skipped: { bytes: 3, newlines: 0, endsWithNewline: false },
      });
    }),
  );

  it.live("posts the exit to the bridge, again while the host is away", () =>
    Effect.gen(function* () {
      const requests: Array<string> = [];
      const server = yield* Effect.acquireRelease(
        Effect.callback<ReturnType<typeof createServer>>((resume) => {
          const one = createServer((request, response) => {
            let body = "";
            request.on("data", (chunk: Buffer) => (body += chunk.toString()));
            request.on("end", () => {
              requests.push(`${request.url} ${request.headers.authorization} ${body}`);
              response.writeHead(requests.length === 1 ? 500 : 200).end("{}");
            });
          });
          one.listen(0, "127.0.0.1", () => resume(Effect.succeed(one)));
        }),
        (one) => Effect.sync(() => one.close()),
      );
      // SAFETY: a listening TCP server has an `AddressInfo`.
      const { port } = server.address() as AddressInfo;
      const handle = yield* local();
      const bridge = { url: `http://127.0.0.1:${port}/7`, token: "it's", taskId: TaskId.make(7) };
      yield* handle.spawn(command(nextId(), "exit 3", { bridge }));
      yield* waitFor(Effect.sync(() => requests.length === 2));
      const exit = `/7/exit Bearer it's {"_tag": "Exit", "exitCode": 3}`;
      assert.deepStrictEqual(requests, [exit, exit]);
    }),
  );
});
