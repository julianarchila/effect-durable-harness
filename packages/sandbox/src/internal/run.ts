/**
 * A durable run: a tool call that starts a process in the Session's sandbox and parks until it ends, holding no
 * invocation meanwhile.
 *
 * The call parks once before it starts the process, because the kernel cleans up (`cancel`) only after calls that
 * parked: an abort from then on ends the process, one that is still starting included.
 *
 * It has admitted by then the tools the process may call (`ToolContext.admit`): the bridge runs each request as a
 * nested call of this one, without waking it (`Bridge.serve`). It wakes only for the process's exit (`ExitSignal`)
 * or, at `wakeAt`, to check on a process whose exit never arrived. The interval doubles at each check that finds the
 * process running, up to eight times `checkAfterMs`.
 *
 * Replay-safe because the sandbox starts an id at most once (`Handle.spawn`): a rerun after a crash finds the process
 * instead of starting a second one.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { BridgeSecret, PATH_PREFIX } from "../Bridge.ts";
import * as Sandbox from "../Sandbox.ts";
import { SandboxProvider, type Handle } from "../SandboxProvider.ts";
import { EXIT_KEY, ExitSignal } from "./exit.ts";
import type { ProgramTools } from "./programTools.ts";

export interface Command {
  /** A shell script. */
  readonly command: string;
  readonly cwd: string | undefined;
  /** What the process may call through the bridge, and the client that calls it. */
  readonly tools: ProgramTools | undefined;
  /** How long the run waits for its exit before it first checks on the process. */
  readonly checkAfterMs: number;
  readonly maxOutputBytes: number;
}

/** How many times in a row the sandbox did not answer. */
const failures = Schema.Number;

/** What the run parked with: before its process started, or after how many checks that found it running. */
const RunCheckpoint = Schema.Union([
  Schema.TaggedStruct("Starting", { failures }),
  Schema.TaggedStruct("Waiting", { failures, checks: Schema.Number }),
]);

/** After this many failures in a row, some 30 s, the call fails. */
const MAX_FAILURES = 5;
type RunCheckpoint = typeof RunCheckpoint.Type;
const decodeCheckpoint = Schema.decodeUnknownOption(RunCheckpoint);

export const RunDetails = Schema.Struct({
  runId: Schema.String,
  exitCode: Schema.optionalKey(Schema.Number),
  status: Schema.Literals(["running", "exited", "lost"]),
});
type RunDetails = typeof RunDetails.Type;

/** The call's process, in the characters `SpawnOptions.id` takes. */
const runId = (call: AgentTool.Call) => call.key("run").replace(/[^A-Za-z0-9_-]/gu, "_");

/** Starts or resumes the run of `call`. */
export const run = Effect.fnUntraced(function* (call: AgentTool.Call, options: Command) {
  const parked = Option.getOrUndefined(decodeCheckpoint(call.checkpoint));
  if (parked === undefined) {
    if (options.tools !== undefined) yield* call.admit({ tools: [...options.tools.names] });
    return AgentTool.sleep({
      checkpoint: { _tag: "Starting", failures: 0 } satisfies RunCheckpoint,
      wakeAt: yield* Clock.currentTimeMillis,
    });
  }
  return yield* resume(call, parked, options).pipe(
    // The process may be running: the call tries again later instead of leaving it behind.
    Effect.catchReason("SandboxError", "Unavailable", (_reason, error) =>
      Effect.gen(function* () {
        if (parked.failures === MAX_FAILURES) {
          yield* Effect.ignore(cancel(call));
          yield* call.output(
            `The sandbox stopped answering, so the command was given up: ${error.message}`,
          );
          return {
            isError: true,
            details: { runId: runId(call), status: "lost" } satisfies RunDetails,
          };
        }
        const failures = parked.failures + 1;
        return AgentTool.sleep({
          checkpoint: { ...parked, failures } satisfies RunCheckpoint,
          wakeAt: (yield* Clock.currentTimeMillis) + 1_000 * 2 ** parked.failures,
        });
      }),
    ),
  );
});

const resume = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  parked: RunCheckpoint,
  options: Command,
) {
  const sandbox = yield* Sandbox.forCall(call);
  const id = runId(call);
  if (parked._tag === "Starting") yield* start(call, sandbox, id, options);

  const exit = yield* call.readSignal(ExitSignal, EXIT_KEY);
  if (Option.isSome(exit) && "value" in exit.value) {
    return yield* finish(call, sandbox, id, exit.value.value.exitCode, options);
  }

  // Woken at `wakeAt`: the exit may never arrive (the runner gave up, or the sandbox lost the process).
  if (parked._tag === "Waiting") {
    const status = yield* sandbox.status(id);
    if (status._tag === "Exited") return yield* finish(call, sandbox, id, status.exitCode, options);
    if (status._tag === "Missing") {
      yield* call.output(
        "The sandbox lost this process (it was reset or replaced); its output is gone.",
      );
      return { isError: true, details: { runId: id, status: "lost" } satisfies RunDetails };
    }
  }

  const checks = parked._tag === "Starting" ? 0 : parked.checks + 1;
  yield* call.details({ runId: id, status: "running" } satisfies RunDetails);
  const now = yield* Clock.currentTimeMillis;
  return AgentTool.sleep({
    checkpoint: { _tag: "Waiting", failures: 0, checks } satisfies RunCheckpoint,
    signals: [ExitSignal.key(EXIT_KEY)],
    wakeAt: now + options.checkAfterMs * 2 ** Math.min(checks, 3),
  });
});

/** Ends the process of an aborted call, or keeps it from starting. Tried a few times: nothing ends it later. */
export const cancel = Effect.fnUntraced(
  function* (call: AgentTool.Call) {
    const sandbox = yield* Sandbox.existing(call);
    if (Option.isSome(sandbox)) yield* sandbox.value.kill(runId(call));
  },
  Effect.retry({
    while: (error) => error._tag === "SandboxError" && error.reason._tag === "Unavailable",
    schedule: Schedule.exponential("200 millis"),
    times: 4,
  }),
);

const start = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  sandbox: Handle,
  id: string,
  { command, cwd, tools }: Command,
) {
  const provider = yield* SandboxProvider;
  const secret = yield* BridgeSecret;
  yield* Effect.forEach(
    tools?.files ?? [],
    (file) => sandbox.writeFile(file.path, file.content, { executable: file.executable }),
    { concurrency: "unbounded", discard: true },
  );
  yield* sandbox.spawn({
    id,
    command,
    cwd,
    searchPaths:
      tools === undefined ? undefined : { PATH: tools.directory, PYTHONPATH: tools.directory },
    bridge: {
      url: `${provider.bridgeUrl}${PATH_PREFIX}/${call.taskId}`,
      token: yield* secret.sign(call.taskId),
      taskId: call.taskId,
    },
  });
});

const finish = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  sandbox: Handle,
  id: string,
  exitCode: number,
  options: Command,
) {
  const { text, skipped } = yield* sandbox.output(id, options.maxOutputBytes);
  yield* call.output(text, skipped);
  yield* call.output(`\n[exit code ${exitCode}]`);
  return {
    isError: exitCode !== 0,
    details: { runId: id, status: "exited", exitCode } satisfies RunDetails,
  };
});
