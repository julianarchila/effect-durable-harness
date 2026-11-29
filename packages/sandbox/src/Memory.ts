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
import * as Scope from "effect/Scope";
import * as Data from "effect/Data";
import { EXIT_KEY, type BridgeRequest, type BridgeResponse } from "./Bridge.ts";
import {
  SandboxError,
  SandboxProvider,
  type Handle,
  type ProcessStatus,
  type SandboxRef,
} from "./Sandbox.ts";

/** A bridge call from a process failed: the tool's error, or a refusal. */
export class ToolCallFailed extends Data.TaggedError("ToolCallFailed")<{
  readonly status: number;
  readonly message: string;
}> {}

/** What a process sees. */
export interface ProcessContext {
  readonly command: string;
  readonly env: Readonly<Record<string, string>>;
  readonly readFile: (path: string) => Option.Option<string>;
  readonly print: (text: string) => Effect.Effect<void>;
  readonly callTool: (
    tool: string,
    args: Record<string, Schema.Json>,
  ) => Effect.Effect<Schema.Json, ToolCallFailed>;
}

/** Runs a command; its success is the exit code. */
export type Interpreter = (context: ProcessContext) => Effect.Effect<number>;

type Serve = (request: BridgeRequest) => Effect.Effect<BridgeResponse>;

interface RunState {
  status: ProcessStatus;
  output: string;
  fiber?: Fiber.Fiber<void> | undefined;
}

interface SandboxState {
  readonly files: Map<string, string>;
  readonly runs: Map<string, RunState>;
}

export interface MemorySandboxes {
  readonly layer: Layer.Layer<SandboxProvider>;
  /** Connects the sandboxes' network to a host's bridge; `undefined` plays a host that is down. */
  readonly connect: (serve: Serve | undefined) => void;
  /** How many processes started under a run id, across sandboxes. */
  readonly spawns: (id: string) => number;
  /** How many sandboxes were made. */
  readonly made: () => number;
  /** Forgets every run of every sandbox, as a replaced container would. */
  readonly reset: Effect.Effect<void>;
}

const BRIDGE_URL = "http://bridge.memory";

export const make = (
  interpreter: Interpreter,
): Effect.Effect<MemorySandboxes, never, Scope.Scope> =>
  Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const sandboxes = new Map<string, SandboxState>();
    const spawned = new Map<string, number>();
    let serve: Serve | undefined;

    /** Sends to the bridge, waiting out a host that is down or busy; at most 10 s. */
    const send = (path: string, token: string, body: Schema.Json) =>
      Effect.gen(function* () {
        for (let attempt = 0; attempt < 500; attempt++) {
          if (serve !== undefined) {
            const response = yield* serve({ path, token, body });
            if (response.status !== 503 && response.status !== 504) return response;
          }
          yield* Effect.sleep("20 millis");
        }
        const timedOut: BridgeResponse = {
          status: 504,
          body: { error: "The harness did not answer" },
        };
        return timedOut;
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
        const base = (env["HARNESS_BRIDGE"] ?? "").slice(BRIDGE_URL.length);
        const token = env["HARNESS_TOKEN"] ?? "";
        const context: ProcessContext = {
          command,
          env,
          readFile: (path) => Option.fromUndefinedOr(state.files.get(path)),
          print: (text) => Effect.sync(() => void (run.output += text)),
          callTool: (tool, args) =>
            Effect.gen(function* () {
              const response = yield* send(`${base}/c${++seq}`, token, {
                _tag: "Call",
                tool,
                args,
              });
              if (response.status === 200) {
                // SAFETY: the bridge answers 200 with `{ ok }` only.
                return (response.body as { readonly ok: Schema.Json }).ok;
              }
              // SAFETY: the bridge's other answers are `{ error }`.
              const message = (response.body as { readonly error?: string }).error ?? "failed";
              return yield* new ToolCallFailed({ status: response.status, message });
            }),
        };
        run.fiber = yield* interpreter(context).pipe(
          Effect.flatMap((exitCode) =>
            Effect.gen(function* () {
              run.status = { _tag: "Exited", exitCode };
              yield* send(`${base}/${EXIT_KEY}`, token, { _tag: "Exit", exitCode });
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
      writeFile: (path, content) => Effect.sync(() => void state.files.set(path, content)),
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
        destroy: (ref) => Effect.sync(() => void sandboxes.delete(ref.id)),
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
        for (const state of sandboxes.values()) {
          for (const run of state.runs.values()) {
            if (run.fiber !== undefined) yield* Fiber.interrupt(run.fiber);
          }
          state.runs.clear();
        }
      }),
    };
  });
