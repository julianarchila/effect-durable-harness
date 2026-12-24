/**
 * Sandboxes in memory, for tests. A process is an Effect the test interprets from its command; it runs in the
 * sandboxes' scope, not the Harness's, so it outlives a Harness that closes, as a container outlives an evicted
 * Durable Object. Its network is a function the test connects to a host's bridge, and disconnects to play a host
 * that is down.
 */
import type * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Cause from "effect/Cause";
import * as Data from "effect/Data";
import * as Exit from "effect/Exit";
import {
  BridgeTimedOut,
  type BridgeError,
  type BridgeMessage,
  type BridgeOk,
  type BridgeRequest,
} from "../Bridge.ts";
import type { TaskId } from "@effect-durable-harness/core/Ids";
import { EXIT_KEY } from "../internal/exit.ts";
import {
  NotFound,
  Refused,
  SandboxError,
  type ProcessStatus,
  type Sandbox,
  type SandboxRef,
  type SpawnOptions,
} from "../Sandbox.ts";
import { SandboxProvider } from "../SandboxProvider.ts";

/**
 * A bridge call from a process failed: the tool's error, or the bridge's refusal (`reason`).
 *
 * @stability unstable
 * @category errors
 * @since 0.4.0
 */
export class ToolCallFailed extends Data.TaggedError("ToolCallFailed")<{
  readonly reason: BridgeError["_tag"];
  readonly message: string;
}> {}

/**
 * What a process sees.
 *
 * @stability unstable
 * @category models
 * @since 0.4.0
 */
export interface ProcessContext {
  readonly command: string;
  /** A file of the sandbox, as text. */
  readonly readFile: (path: string) => Option.Option<string>;
  /** Writes a file of the sandbox. */
  readonly writeFile: (path: string, content: string | Uint8Array) => Effect.Effect<void>;
  readonly print: (text: string) => Effect.Effect<void>;
  readonly callTool: (
    tool: string,
    args: Record<string, Schema.Json>,
  ) => Effect.Effect<Schema.Json, ToolCallFailed>;
}

/**
 * Runs a command; its success is the exit code.
 *
 * @stability unstable
 * @category models
 * @since 0.4.0
 */
export type Interpreter = (context: ProcessContext) => Effect.Effect<number>;

type Serve = (request: BridgeRequest) => Effect.Effect<BridgeOk, BridgeError>;

interface RunState {
  status: ProcessStatus;
  output: string;
  fiber?: Fiber.Fiber<void> | undefined;
}

interface SandboxState {
  readonly files: Map<string, Uint8Array>;
  readonly runs: Map<string, RunState>;
}

/**
 * The sandboxes of one test, and its hold on them.
 *
 * @stability unstable
 * @category models
 * @since 0.4.0
 */
export interface MemorySandboxes {
  readonly layer: Layer.Layer<SandboxProvider>;
  /** Connects the sandboxes' network to a host's bridge; `undefined` plays a host that is down. */
  readonly connect: (serve: Serve | undefined) => void;
  /** How many processes started under a run id, across sandboxes. */
  readonly spawns: (id: string) => number;
  /** How many sandboxes exist. */
  readonly made: () => number;
  /** Forgets every run of every sandbox, as a replaced container would. */
  readonly reset: Effect.Effect<void>;
}

const BRIDGE_URL = "http://bridge.memory";

const readText = (state: SandboxState) => (path: string) =>
  Option.map(Option.fromUndefinedOr(state.files.get(path)), (bytes) =>
    new TextDecoder().decode(bytes),
  );

const writeBytes = (state: SandboxState) => (path: string, content: string | Uint8Array) =>
  Effect.sync(() => {
    state.files.set(
      path,
      Predicate.isString(content) ? new TextEncoder().encode(content) : content,
    );
  });

/** Kills every process and forgets its run. */
const stopRuns = (state: SandboxState) =>
  Effect.gen(function* () {
    for (const run of state.runs.values()) {
      if (run.fiber !== undefined) yield* Fiber.interrupt(run.fiber);
    }
    state.runs.clear();
  });

/**
 * Sandboxes whose processes `interpreter` runs. They live as long as the scope.
 *
 * @stability unstable
 * @category constructors
 * @since 0.4.0
 */
export const make = (
  interpreter: Interpreter,
): Effect.Effect<MemorySandboxes, never, Scope.Scope> =>
  Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const sandboxes = new Map<string, SandboxState>();
    /** The sandbox of each key: a key whose sandbox was destroyed gets another, with an id of its own. */
    const idOf = new Map<string, string>();
    let made = 0;
    const spawned = new Map<string, number>();
    let serve: Serve | undefined;

    /** Sends to the bridge, waiting out a host that is down or timed out; at most 10 s. */
    const send = (taskId: TaskId, key: string, token: string, message: BridgeMessage) =>
      Effect.gen(function* () {
        for (let attempt = 0; attempt < 500; attempt++) {
          if (serve !== undefined) {
            const sent = yield* Effect.exit(
              serve({ taskId, key, authorization: `Bearer ${token}`, message }),
            );
            if (Exit.isSuccess(sent)) return sent.value;
            // A defect is a host that went away with the request, which a process sees as a 500: it tries again.
            const refused = Option.getOrUndefined(Cause.findErrorOption(sent.cause));
            if (refused !== undefined && refused._tag !== "BridgeTimedOut") {
              return yield* Effect.fail(refused);
            }
          }
          yield* Effect.sleep("20 millis");
        }
        return yield* new BridgeTimedOut({ message: "The harness did not answer" });
      });

    const startProcess = (
      state: SandboxState,
      { id, command, bridge: { taskId, token } }: SpawnOptions,
    ) =>
      Effect.gen(function* () {
        const run: RunState = { status: { _tag: "Running" }, output: "" };
        state.runs.set(id, run);
        spawned.set(id, (spawned.get(id) ?? 0) + 1);
        let seq = 0;
        const context: ProcessContext = {
          command,
          readFile: readText(state),
          writeFile: writeBytes(state),
          print: (text) => Effect.sync(() => void (run.output += text)),
          callTool: (tool, args) =>
            send(taskId, `c${++seq}`, token, { _tag: "Call", tool, args }).pipe(
              Effect.map((reply) => reply.ok),
              Effect.mapError(
                (error) => new ToolCallFailed({ reason: error._tag, message: error.message }),
              ),
            ),
        };
        run.fiber = yield* interpreter(context).pipe(
          Effect.flatMap((exitCode) =>
            Effect.gen(function* () {
              run.status = { _tag: "Exited", exitCode };
              yield* Effect.ignore(send(taskId, EXIT_KEY, token, { _tag: "Exit", exitCode }));
            }),
          ),
          Effect.asVoid,
          Effect.forkIn(scope),
        );
      });

    const connected = (ref: SandboxRef, state: SandboxState): Sandbox => ({
      ref,
      exec: (command) =>
        Effect.gen(function* () {
          let stdout = "";
          const exitCode = yield* interpreter({
            command,
            readFile: readText(state),
            writeFile: writeBytes(state),
            print: (text) => Effect.sync(() => void (stdout += text)),
            callTool: () => Effect.die(new Error("Only a spawned process reaches the bridge")),
          });
          return { exitCode, stdout, stderr: "" };
        }),
      readFile: (path) => Effect.sync(() => Option.fromUndefinedOr(state.files.get(path))),
      writeFile: (path, content) =>
        Effect.sync(() => {
          const bytes = Predicate.isString(content) ? new TextEncoder().encode(content) : content;
          state.files.set(path, bytes);
        }),
      read: (path, range) =>
        Stream.suspend(() => {
          const bytes = state.files.get(path);
          if (bytes === undefined) {
            return Stream.fail(
              new SandboxError({
                reason: new Refused({ message: `Cannot read ${path}: there is no such file` }),
              }),
            );
          }
          const offset = range?.offset ?? 0;
          const end = range?.length === undefined ? bytes.length : offset + range.length;
          if (![offset, end].every((count) => Number.isSafeInteger(count) && count >= 0)) {
            return Stream.fail(
              new SandboxError({
                reason: new Refused({
                  message: `Cannot read ${path}: a range is of whole bytes, from 0`,
                }),
              }),
            );
          }
          return offset >= bytes.length
            ? Stream.empty
            : Stream.succeed(bytes.subarray(offset, end));
        }),
      write: (path, content) =>
        Effect.map(Stream.mkUint8Array(content), (bytes) => {
          state.files.set(path, bytes);
        }),
      sizes: (paths) =>
        Effect.sync(() =>
          paths.map((path) =>
            Option.map(Option.fromUndefinedOr(state.files.get(path)), (bytes) => bytes.length),
          ),
        ),
      spawn: (options) =>
        Effect.suspend(() =>
          state.runs.has(options.id) ? Effect.void : startProcess(state, options),
        ),
      status: (id) => Effect.sync(() => state.runs.get(id)?.status ?? { _tag: "Missing" }),
      output: (id, maxBytes) =>
        Effect.sync(() => {
          const bytes = new TextEncoder().encode(state.runs.get(id)?.output ?? "");
          const at = Math.max(0, bytes.length - maxBytes);
          const text = new TextDecoder().decode(bytes.subarray(at));
          if (at === 0) return { text, skipped: undefined };
          const before = new TextDecoder().decode(bytes.subarray(0, at));
          return {
            text,
            skipped: {
              bytes: at,
              newlines: before.split("\n").length - 1,
              endsWithNewline: before.endsWith("\n"),
            },
          };
        }),
      kill: (id) =>
        Effect.gen(function* () {
          const run = state.runs.get(id);
          if (run?.status._tag === "Exited") return;
          const killed: ProcessStatus = { _tag: "Exited", exitCode: -1 };
          if (run === undefined) return void state.runs.set(id, { status: killed, output: "" });
          run.status = killed;
          if (run.fiber !== undefined) yield* Fiber.interrupt(run.fiber);
        }),
    });

    const layer = Layer.succeed(
      SandboxProvider,
      SandboxProvider.of({
        bridgeUrl: BRIDGE_URL,
        ensure: (key) =>
          Effect.sync(() => {
            const existing = idOf.get(key);
            if (existing !== undefined && sandboxes.has(existing)) {
              return { provider: "memory", id: existing };
            }
            const id = `${key}-${++made}`;
            idOf.set(key, id);
            sandboxes.set(id, { files: new Map(), runs: new Map() });
            return { provider: "memory", id };
          }),
        connect: (ref) =>
          Effect.gen(function* () {
            const state = sandboxes.get(ref.id);
            if (state === undefined) {
              return yield* new SandboxError({
                reason: new NotFound({ message: `No sandbox ${ref.id}` }),
              });
            }
            return connected(ref, state);
          }),
        destroy: (ref) =>
          Effect.gen(function* () {
            const state = sandboxes.get(ref.id);
            sandboxes.delete(ref.id);
            if (state !== undefined) yield* stopRuns(state);
          }),
      }),
    );

    return {
      layer,
      connect: (next) => {
        serve = next;
      },
      spawns: (id) => spawned.get(id) ?? 0,
      made: () => sandboxes.size,
      reset: Effect.gen(function* () {
        for (const state of sandboxes.values()) yield* stopRuns(state);
      }),
    };
  });
