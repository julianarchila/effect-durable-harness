/**
 * A durable run: a tool call that starts a process in the conversation's sandbox and parks until it ends, holding
 * no invocation meanwhile.
 *
 * Before it starts the process, the call admits the tools the process may call (`ToolContext.admit`): the bridge
 * runs each request as a nested call of this one, without waking it (`Bridge.serve`). The call wakes only for the
 * process's exit (`ExitSignal`) or, at `wakeAt`, to check on a process whose exit never arrived. The interval
 * doubles at each check that finds the process running, up to eight times `checkAfterMs`.
 *
 * Replay-safe because the sandbox starts a run id once (`Handle.spawn`): a rerun after a crash finds the process
 * instead of starting a second one.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { BridgeSecret, EXIT_KEY, ExitSignal, PATH_PREFIX } from "./Bridge.ts";
import { SandboxProvider, acquire, runId, type Handle } from "./Sandbox.ts";

/** What a run needs besides the call. */
export interface RunOptions {
  /** A shell line. */
  readonly command: string;
  readonly cwd?: string | undefined;
  readonly env?: Readonly<Record<string, string>> | undefined;
  /** Tools the process may call through the bridge. */
  readonly tools: ReadonlySet<string>;
  /** How long a run waits for its exit before it first checks on the process. */
  readonly checkAfterMs: number;
  readonly maxOutputBytes: number;
}

/** What the run parked with: how many checks found the process running. */
const RunCheckpoint = Schema.Struct({ checks: Schema.Number });
type RunCheckpoint = typeof RunCheckpoint.Type;
const decodeCheckpoint = Schema.decodeUnknownOption(RunCheckpoint);

export const RunDetails = Schema.Struct({
  runId: Schema.String,
  exitCode: Schema.optionalKey(Schema.Number),
  status: Schema.Literals(["running", "exited", "lost"]),
});
export type RunDetails = typeof RunDetails.Type;

/** Starts or resumes the run of `call`. */
export const run = Effect.fnUntraced(function* (call: AgentTool.Call, options: RunOptions) {
  const sandbox = yield* acquire(call);
  const id = runId(call.key("run"));
  const previous = decodeCheckpoint(call.checkpoint);
  if (Option.isNone(previous)) yield* start(call, sandbox, id, options);

  const exit = yield* call.readSignal(ExitSignal, EXIT_KEY);
  if (Option.isSome(exit) && "value" in exit.value) return yield* finish(sandbox, id, options);

  // Woken at `wakeAt`: the exit may never arrive (the runner gave up, or the sandbox lost the process).
  if (Option.isSome(previous)) {
    const status = yield* sandbox.status(id);
    if (status._tag === "Exited") return yield* finish(sandbox, id, options);
    if (status._tag === "Missing") {
      return AgentTool.text(
        "The sandbox lost this process (it was reset or replaced); its output is gone.",
        { details: { runId: id, status: "lost" } satisfies RunDetails },
      );
    }
  }

  const checks = Option.match(previous, { onNone: () => 0, onSome: (state) => state.checks + 1 });
  const now = yield* Clock.currentTimeMillis;
  yield* call.details({ runId: id, status: "running" } satisfies RunDetails);
  return AgentTool.sleep({
    checkpoint: { checks } satisfies RunCheckpoint,
    signals: [ExitSignal.key(EXIT_KEY)],
    wakeAt: now + options.checkAfterMs * 2 ** Math.min(checks, 3),
  });
});

/** Kills the run of a parked call that was aborted. */
export const cancel = Effect.fnUntraced(function* (call: AgentTool.Call) {
  const sandbox = yield* acquire(call);
  yield* sandbox.kill(runId(call.key("run")));
});

/** First run: the tools the process may call, then the process, once per id. */
const start = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  sandbox: Handle,
  id: string,
  options: RunOptions,
) {
  const provider = yield* SandboxProvider;
  const secret = yield* BridgeSecret;
  if (options.tools.size > 0) yield* call.admit({ tools: [...options.tools] });
  const token = yield* secret.sign(call.taskId);
  yield* sandbox.spawn({
    id,
    command: options.command,
    cwd: options.cwd,
    env: {
      ...options.env,
      HARNESS_BRIDGE: `${provider.bridgeUrl}${PATH_PREFIX}/${call.taskId}`,
      HARNESS_TOKEN: token,
    },
  });
});

const finish = Effect.fnUntraced(function* (sandbox: Handle, id: string, options: RunOptions) {
  const status = yield* sandbox.status(id);
  const exitCode = status._tag === "Exited" ? status.exitCode : -1;
  const output = yield* sandbox.output(id, options.maxOutputBytes);
  return {
    output: [{ type: "text" as const, text: `${output}\n[exit code ${exitCode}]` }],
    isError: exitCode !== 0,
    details: { runId: id, status: "exited", exitCode } satisfies RunDetails,
  };
});
