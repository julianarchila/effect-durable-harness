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
import * as Data from "effect/Data";
import {
  BridgeTimedOut,
  EXIT_KEY,
  type BridgeError,
  type BridgeMessage,
  type BridgeOk,
  type BridgeRequest,
} from "./Bridge.ts";
import { TaskId } from "@effect-durable-harness/core/Ids";
import {
  SandboxError,
  SandboxProvider,
  type Handle,
  type ProcessStatus,
  type SandboxRef,
} from "./Sandbox.ts";

/** A bridge call from a process failed: the tool's error, or the bridge's refusal (`reason`). */
export class ToolCallFailed extends Data.TaggedError("ToolCallFailed")<{
  readonly reason: BridgeError["_tag"];
  readonly message: string;
}> {}

/** What a process sees. */
export interface ProcessContext {
  readonly command: string;
  readonly env: Readonly<Record<string, string>>;
  /** A file of the sandbox, as text. */
  readonly readFile: (path: string) => Option.Option<string>;
  readonly print: (text: string) => Effect.Effect<void>;
  readonly callTool: (
    tool: string,
    args: Record<string, Schema.Json>,
  ) => Effect.Effect<Schema.Json, ToolCallFailed>;
}

/** Runs a command; its success is the exit code. */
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

/** Kills every process and forgets its run. */
const stopRuns = (state: SandboxState) =>
  Effect.gen(function* () {
    for (const run of state.runs.values()) {
      if (run.fiber !== undefined) yield* Fiber.interrupt(run.fiber);
    }
    state.runs.clear();
  });

export const make = (
  interpreter: Interpreter,
): Effect.Effect<MemorySandboxes, never, Scope.Scope> =>
  Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const sandboxes = new Map<string, SandboxState>();
    const spawned = new Map<string, number>();
    let serve: Serve | undefined;

    /** Sends to the bridge, waiting out a host that is down or timed out; at most 10 s. */
    const send = (taskId: TaskId, key: string, token: string, message: BridgeMessage) =>
      Effect.gen(function* () {
        for (let attempt = 0; attempt < 500; attempt++) {
          if (serve !== undefined) {
            const sent = yield* Effect.result(
              serve({ taskId, key, authorization: `Bearer ${token}`, message }),
            );
            if (sent._tag === "Success") return sent.success;
            if (sent.failure._tag !== "BridgeTimedOut") return yield* Effect.fail(sent.failure);
          }
          yield* Effect.sleep("20 millis");
        }
        return yield* new BridgeTimedOut({ message: "The harness did not answer" });
      });

    const startProcess = (
      state: SandboxState,
      id: string,
      command: string,
      env: Record<string, string>,
    ) =>
      Effect.gen(function* () {
        const run: RunState = { status: { _tag: "Running" }, output: "" };
        state.runs.set(id, run);
        spawned.set(id, (spawned.get(id) ?? 0) + 1);
        let seq = 0;
        // `HARNESS_BRIDGE` ends in the call's task id, as the bridge's path does.
        const taskId = TaskId.make(Number((env["HARNESS_BRIDGE"] ?? "").split("/").at(-1)));
        const token = env["HARNESS_TOKEN"] ?? "";
        const context: ProcessContext = {
          command,
          env,
          readFile: (path) =>
            Option.map(Option.fromUndefinedOr(state.files.get(path)), (bytes) =>
              new TextDecoder().decode(bytes),
            ),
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

    const handle = (ref: SandboxRef, state: SandboxState): Handle => ({
      ref,
      exec: () => Effect.succeed({ exitCode: 0, stdout: "", stderr: "" }),
      readFile: (path) => Effect.succeed(Option.fromUndefinedOr(state.files.get(path))),
      writeFile: (path, content) =>
        Effect.sync(() => {
          const bytes = Predicate.isString(content) ? new TextEncoder().encode(content) : content;
          state.files.set(path, bytes);
        }),
      spawn: (options) =>
        Effect.gen(function* () {
          if (state.runs.has(options.id)) return { _tag: "AlreadyStarted" } as const;
          yield* startProcess(state, options.id, options.command, {
            ...options.env,
            HARNESS_RUN_DIR: `/tmp/harness/runs/${options.id}`,
          });
          return { _tag: "Started" } as const;
        }),
      status: (id) => Effect.succeed(state.runs.get(id)?.status ?? { _tag: "Missing" }),
      output: (id, maxBytes) => Effect.succeed((state.runs.get(id)?.output ?? "").slice(-maxBytes)),
      kill: (id) =>
        Effect.gen(function* () {
          const run = state.runs.get(id);
          if (run?.fiber === undefined || run.status._tag !== "Running") return;
          yield* Fiber.interrupt(run.fiber);
          run.status = { _tag: "Exited", exitCode: 137 };
        }),
    });

    const layer = Layer.succeed(
      SandboxProvider,
      SandboxProvider.of({
        bridgeUrl: BRIDGE_URL,
        ensure: (key) =>
          Effect.sync(() => {
            if (!sandboxes.has(key)) sandboxes.set(key, { files: new Map(), runs: new Map() });
            return { provider: "memory", id: key };
          }),
        connect: (ref) =>
          Effect.gen(function* () {
            const state = sandboxes.get(ref.id);
            if (state === undefined) {
              return yield* new SandboxError({ message: `No sandbox ${ref.id}` });
            }
            return handle(ref, state);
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
