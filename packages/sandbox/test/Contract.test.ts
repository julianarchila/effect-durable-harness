// What every `Sandbox` guarantees, run against the memory sandbox and against `Posix.make` on this machine's `sh`; then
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
import * as Stream from "effect/Stream";
import * as Posix from "../src/Posix.ts";
import type { Sandbox, SpawnOptions } from "../src/Sandbox.ts";
import { SandboxProvider } from "../src/SandboxProvider.ts";
import * as MemorySandbox from "../src/testing/MemorySandbox.ts";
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

const exited = (sandbox: Sandbox, id: string) =>
  waitFor(Effect.map(sandbox.status(id), (status) => status._tag === "Exited"));

const LINES = 2_000;

/** `length` bytes of a file whose byte `n` is `n % 251`, from `offset`. */
const patterned = (offset: number, length: number) =>
  Uint8Array.from({ length }, (_, index) => (offset + index) % 251);

const contract = (name: string, make: Effect.Effect<Sandbox, never, Scope.Scope>) =>
  describe(name, () => {
    it.live("writes a file whole and reads it back; a missing one is none", () =>
      Effect.gen(function* () {
        const sandbox = yield* make;
        const path = `/tmp/harness/test/${nextId()} it's/file`;
        yield* sandbox.writeFile(path, new Uint8Array([0, 255, 10]));
        const read = yield* sandbox.readFile(path);
        assert.deepStrictEqual(Option.getOrUndefined(read), new Uint8Array([0, 255, 10]));
        assert.isTrue(Option.isNone(yield* sandbox.readFile(`${path}.missing`)));
      }),
    );

    it.live("writes a stream to a file and reads it back in pieces, whole or a range", () =>
      Effect.gen(function* () {
        const sandbox = yield* make;
        const path = `/tmp/harness/test/${nextId()} it's/long.bin`;
        // 2.5 MiB in chunks that end on no piece's boundary; byte `n` is `n % 251`.
        const SIZE = 2.5 * 1024 * 1024;
        const CHUNK = 300_007;
        const content = Stream.map(Stream.range(0, Math.ceil(SIZE / CHUNK) - 1), (index) =>
          patterned(index * CHUNK, Math.min(CHUNK, SIZE - index * CHUNK)),
        );
        yield* sandbox.write(path, content);
        assert.deepStrictEqual(yield* sandbox.sizes([path, `${path}.missing`, "/tmp"]), [
          Option.some(SIZE),
          Option.none(),
          Option.none(),
        ]);
        const pieces = yield* Stream.runCollect(sandbox.read(path));
        assert.strictEqual(
          pieces.reduce((total, piece) => total + piece.length, 0),
          SIZE,
        );
        const range = (offset: number, length?: number) =>
          Stream.mkUint8Array(sandbox.read(path, { offset, length }));
        assert.deepStrictEqual(yield* range(0, 5), patterned(0, 5));
        assert.deepStrictEqual(yield* range(1024 * 1024 - 2, 4), patterned(1024 * 1024 - 2, 4));
        assert.deepStrictEqual(yield* range(SIZE - 3), patterned(SIZE - 3, 3));
        assert.deepStrictEqual(yield* range(SIZE - 3, 100), patterned(SIZE - 3, 3));
        assert.deepStrictEqual(yield* range(SIZE + 10), new Uint8Array(0));
        // The same bytes whole, as `readFile` answers them.
        const whole = Option.getOrThrow(yield* sandbox.readFile(path));
        assert.strictEqual(whole.length, SIZE);
        assert.deepStrictEqual(whole.subarray(CHUNK - 2, CHUNK + 2), patterned(CHUNK - 2, 4));
        // Writing again replaces the file, also with nothing.
        yield* sandbox.write(path, Stream.empty);
        assert.deepStrictEqual(yield* sandbox.sizes([path]), [Option.some(0)]);
        assert.deepStrictEqual(yield* Stream.mkUint8Array(sandbox.read(path)), new Uint8Array(0));
      }),
    );

    it.live(
      "fails to read a file that is not there, and keeps nothing of a stream that fails",
      () =>
        Effect.gen(function* () {
          const sandbox = yield* make;
          const path = `/tmp/harness/test/${nextId()}/file`;
          const missing = yield* Effect.flip(Stream.runDrain(sandbox.read(path)));
          assert.strictEqual(missing.reason._tag, "Refused");
          // No bytes of a file that is not there are still not there.
          const none = yield* Effect.flip(
            Stream.runDrain(sandbox.read(path, { offset: 0, length: 0 })),
          );
          assert.strictEqual(none.reason._tag, "Refused");
          yield* sandbox.writeFile(path, "first");
          assert.deepStrictEqual(
            yield* Stream.mkUint8Array(sandbox.read(path, { offset: 2, length: 0 })),
            new Uint8Array(0),
          );
          for (const range of [{ offset: -1 }, { offset: 0.5 }, { offset: 0, length: -2 }]) {
            const refused = yield* Effect.flip(Stream.runDrain(sandbox.read(path, range)));
            assert.strictEqual(refused.reason._tag, "Refused");
          }
          const broken = Stream.concat(
            Stream.succeed(new Uint8Array(2 * 1024 * 1024)),
            Stream.fail("the source broke" as const),
          );
          assert.strictEqual(yield* Effect.flip(sandbox.write(path, broken)), "the source broke");
          assert.deepStrictEqual(
            Option.map(yield* sandbox.readFile(path), (bytes) => new TextDecoder().decode(bytes)),
            Option.some("first"),
          );
        }),
    );

    it.live("runs a process and keeps its output and exit code", () =>
      Effect.gen(function* () {
        const sandbox = yield* make;
        const id = nextId();
        assert.deepStrictEqual(yield* sandbox.status(id), { _tag: "Missing" });
        yield* sandbox.spawn(command(id, "echo hello; exit 3"));
        yield* exited(sandbox, id);
        assert.deepStrictEqual(yield* sandbox.status(id), { _tag: "Exited", exitCode: 3 });
        assert.deepStrictEqual(yield* sandbox.output(id, 100), {
          text: "hello\n",
          skipped: undefined,
        });
      }),
    );

    it.live("starts an id once, however many times it is asked to", () =>
      Effect.gen(function* () {
        const sandbox = yield* make;
        const id = nextId();
        const spawn = sandbox.spawn(command(id, "echo hello; exit 3"));
        yield* Effect.all(
          Array.from({ length: 8 }, () => spawn),
          { concurrency: "unbounded" },
        );
        yield* exited(sandbox, id);
        yield* spawn;
        assert.strictEqual((yield* sandbox.output(id, 100)).text, "hello\n");
      }),
    );

    it.live("ends a running process", () =>
      Effect.gen(function* () {
        const sandbox = yield* make;
        const id = nextId();
        yield* sandbox.spawn(command(id, "sleep 300"));
        assert.strictEqual((yield* sandbox.status(id))._tag, "Running");
        yield* sandbox.kill(id);
        yield* exited(sandbox, id);
      }),
    );

    it.live("keeps an id killed before it started from ever starting", () =>
      Effect.gen(function* () {
        const sandbox = yield* make;
        const id = nextId();
        yield* sandbox.kill(id);
        yield* sandbox.spawn(command(id, "echo hello; exit 3"));
        // Its runner records its pid before it finds the id killed, and is running until it ends.
        yield* exited(sandbox, id);
        assert.deepStrictEqual(yield* sandbox.status(id), { _tag: "Exited", exitCode: -1 });
        assert.strictEqual((yield* sandbox.output(id, 100)).text, "");
      }),
    );

    it.live("keeps the end of a long output, and says what it left out", () =>
      Effect.gen(function* () {
        const sandbox = yield* make;
        const id = nextId();
        yield* sandbox.spawn(command(id, `seq 1 ${LINES}`));
        yield* exited(sandbox, id);
        const whole = Array.from({ length: LINES }, (_, index) => `${index + 1}\n`).join("");
        assert.deepStrictEqual(yield* sandbox.output(id, 10), {
          text: whole.slice(-10),
          skipped: { bytes: whole.length - 10, newlines: LINES - 2, endsWithNewline: true },
        });
      }),
    );
  });

/** The contract's commands, for the memory sandbox. */
const interpreter: MemorySandbox.Interpreter = ({ command: line, print }) => {
  if (line === "sleep 300") return Effect.never;
  if (line === "echo hello; exit 3") return Effect.as(print("hello\n"), 3);
  const seq = Array.from({ length: LINES }, (_, index) => `${index + 1}\n`);
  return Effect.as(print(seq.join("")), 0);
};

const memory = Effect.gen(function* () {
  const sandboxes = yield* MemorySandbox.make(interpreter);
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
    return { ...Posix.make({ provider: "local", id: directory }, exec), run: exec };
  });

contract("the memory sandbox", memory);
contract("a machine with a shell", local());

describe("Posix", () => {
  it.live("writes no file where a directory is, and leaves nothing beside it", () =>
    Effect.gen(function* () {
      const sandbox = yield* local();
      const directory = `/tmp/harness/test/${nextId()}`;
      yield* sandbox.writeFile(`${directory}/taken/inside`, "kept");
      const content = Stream.succeed(new Uint8Array(3));
      const streamed = yield* Effect.flip(sandbox.write(`${directory}/taken`, content));
      assert.include(streamed.message, "it is a directory");
      const whole = yield* Effect.flip(sandbox.writeFile(`${directory}/taken`, "text"));
      assert.include(whole.message, "it is a directory");
      const listed = yield* sandbox.exec(`ls -A ${directory} ${directory}/taken`);
      assert.strictEqual(listed.stdout, `${directory}:\ntaken\n\n${directory}/taken:\ninside\n`);
    }),
  );

  it.live("adds search paths before the image's own, and runs in its directory by default", () =>
    Effect.gen(function* () {
      const sandbox = yield* local({ PATH: `/image/bin:${process.env["PATH"]}`, PYTHONPATH: "" });
      const id = nextId();
      const searchPaths = { PATH: "/tools", PYTHONPATH: "/tools" };
      yield* sandbox.spawn(
        command(id, `echo "\${PATH%%:/usr*}"; echo "$PYTHONPATH"; pwd`, { searchPaths }),
      );
      yield* exited(sandbox, id);
      const [path, pythonPath, cwd] = (yield* sandbox.output(id, 10_000)).text.split("\n");
      assert.match(path!, /^\/tools:\/image\/bin/u);
      assert.strictEqual(pythonPath, "/tools");
      assert.strictEqual(cwd, sandbox.ref.id);
    }),
  );

  it.live("says when the directory does not exist, and when the image lacks a program", () =>
    Effect.gen(function* () {
      const id = nextId();
      const sandbox = yield* local();
      yield* sandbox.spawn(command(id, "pwd", { cwd: "/no/such" }));
      yield* exited(sandbox, id);
      assert.deepStrictEqual(yield* sandbox.status(id), { _tag: "Exited", exitCode: 1 });
      assert.include((yield* sandbox.output(id, 100)).text, "/no/such does not exist");

      // `sh` itself is found, and nothing it needs.
      const bare = yield* local({ PATH: "/no/such" });
      const error = yield* Effect.flip(bare.spawn(command(nextId(), "true")));
      assert.strictEqual(error.reason._tag, "Refused");
      assert.strictEqual(error.message, "Cannot start the command: the image has no python3");
    }),
  );

  it.live("starts a command whose first spawn was cut off before its process", () =>
    Effect.gen(function* () {
      const sandbox = yield* local();
      const id = nextId();
      yield* sandbox.exec(`mkdir -p /tmp/harness/runs/${id}`);
      yield* sandbox.spawn(command(id, "echo hello"));
      yield* exited(sandbox, id);
      assert.strictEqual((yield* sandbox.output(id, 100)).text, "hello\n");
    }),
  );

  it.live("runs a command once, however many spawns race", () =>
    Effect.gen(function* () {
      const sandbox = yield* local();
      const id = nextId();
      const spawn = sandbox.spawn(command(id, `echo ran >> ${id}; sleep 0.2`));
      yield* Effect.all(
        Array.from({ length: 8 }, () => spawn),
        { concurrency: "unbounded" },
      );
      yield* exited(sandbox, id);
      // A second process would have started by now.
      yield* Effect.sleep("500 millis");
      assert.strictEqual((yield* sandbox.exec(`cat ${id}`)).stdout, "ran\n");
    }),
  );

  it.live("uses no input that was cut off", () =>
    Effect.gen(function* () {
      const whole = yield* local();
      const cut = Posix.make(whole.ref, (argv, options) =>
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
      const sandbox = yield* local();
      const id = nextId();
      yield* sandbox.spawn(command(id, "sleep 300 & echo $!; wait"));
      yield* waitFor(Effect.map(sandbox.output(id, 100), ({ text }) => text.endsWith("\n")));
      const pid = (yield* sandbox.output(id, 100)).text.trim();
      yield* sandbox.kill(id);
      yield* waitFor(
        Effect.map(sandbox.exec(`kill -0 ${pid} 2>/dev/null`), ({ exitCode }) => exitCode !== 0),
      );
    }),
  );

  it.live("does not cut a character in half", () =>
    Effect.gen(function* () {
      const sandbox = yield* local();
      const id = nextId();
      yield* sandbox.spawn(command(id, "printf 'aé€'"));
      yield* exited(sandbox, id);
      assert.deepStrictEqual(yield* sandbox.output(id, 4), {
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
      const sandbox = yield* local();
      const bridge = { url: `http://127.0.0.1:${port}/7`, token: "it's", taskId: TaskId.make(7) };
      yield* sandbox.spawn(command(nextId(), "exit 3", { bridge }));
      yield* waitFor(Effect.sync(() => requests.length === 2));
      const exit = `/7/exit Bearer it's {"_tag": "Exit", "exitCode": 3}`;
      assert.deepStrictEqual(requests, [exit, exit]);
    }),
  );
});
