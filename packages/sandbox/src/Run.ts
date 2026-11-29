/**
 * A durable run: a tool call that starts a process in the conversation's sandbox and parks until it ends, holding
 * no invocation meanwhile. The process may call tools through the bridge; each request wakes the call, which runs
 * the tool as a keyed nested call and parks again.
 *
 * Replay-safe because the sandbox starts a run id once (`Handle.spawn`): a rerun after a crash finds the process
 * instead of starting a second one.
 *
 * The park sleeps on signals only, never with a deadline: a deadline that passes marks every listed key that holds
 * nothing as expired, and a later request under it would be refused. A watchdog task wakes it on its own key
 * instead, to check on a process whose exit never arrived.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import { TaskIdValue } from "@effect-durable-harness/core/Ids";
import * as Signal from "@effect-durable-harness/core/Signal";
import * as Task from "@effect-durable-harness/core/Task";
import { Tx } from "@effect-durable-harness/core/Tx";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import {
  BridgeSecret,
  BridgeSignal,
  EXIT_KEY,
  PATH_PREFIX,
  Replies,
  callKey,
  type BridgeMessage,
  type Reply,
} from "./Bridge.ts";
import { SandboxProvider, acquire, runId, type Handle } from "./Sandbox.ts";

/** Fired by a watchdog under `w<n>`. */
export const WatchdogSignal = Signal.make("sandbox.watchdog", { version: 1, schema: Schema.Null });

/** Sleeps until `at`, then signals the run; a run that already ended refuses the signal. */
export const Watchdog = Task.make("sandbox.watchdog", {
  version: 1,
  input: Schema.Struct({ parent: TaskIdValue, key: Schema.String, at: Schema.Number }),
  checkpoint: Schema.Union([
    Schema.Struct({ phase: Schema.Literal("wait") }),
    Schema.Struct({ phase: Schema.Literal("fire") }),
  ]),
  result: Schema.Null,
  initial: () => ({ phase: "wait" as const }),
  phases: {
    wait: (task, run) => run.sleepUntil(task.input.at, { phase: "fire" }),
    fire: (task, run) =>
      run.commit(
        Effect.gen(function* () {
          const tx = yield* Tx;
          yield* tx.signal(task.input.parent, WatchdogSignal, task.input.key, null);
          return Task.complete(null);
        }),
      ),
  },
  abort: (_task, run) => run.aborted,
});

/** What a run needs besides the call. */
export interface RunOptions {
  /** A shell line. */
  readonly command: string;
  readonly cwd?: string | undefined;
  readonly env?: Readonly<Record<string, string>> | undefined;
  /** Tools the process may call through the bridge. */
  readonly tools: ReadonlySet<string>;
  /** How long a run waits for its exit before it checks on the process. */
  readonly checkAfterMs: number;
  /** How many tool calls a process may have in flight; the run listens on that many keys. */
  readonly window: number;
  readonly maxOutputBytes: number;
}

/** What the run parked with. */
const RunCheckpoint = Schema.Struct({
  /** The lowest call `seq` not answered yet. */
  next: Schema.Number,
  /** Answered calls above `next`. */
  done: Schema.Array(Schema.Number),
  /** The current watchdog's number. */
  watchdog: Schema.Number,
  calls: Schema.Number,
});
type RunCheckpoint = typeof RunCheckpoint.Type;
const decodeCheckpoint = Schema.decodeUnknownOption(RunCheckpoint);

export const RunDetails = Schema.Struct({
  runId: Schema.String,
  exitCode: Schema.optionalKey(Schema.Number),
  calls: Schema.Number,
  status: Schema.Literals(["running", "exited", "lost"]),
});
export type RunDetails = typeof RunDetails.Type;

/** Starts or resumes the run of `call`. */
export const run = Effect.fnUntraced(function* (call: AgentTool.Call, options: RunOptions) {
  const sandbox = yield* acquire(call);
  const id = runId(call.key("run"));
  const previous = decodeCheckpoint(call.checkpoint);
  if (Option.isNone(previous)) yield* start(call, sandbox, id, options);
  let state: RunCheckpoint = Option.getOrElse(previous, () => ({
    next: 1,
    done: [],
    watchdog: 0,
    calls: 0,
  }));

  // Answer every request that came, whichever key woke the call.
  const window = windowOf(state, options.window);
  const arrived = yield* Effect.forEach(window, (seq) =>
    Effect.map(call.readSignal(BridgeSignal, callKey(seq)), (signal) =>
      Option.flatMap(signal, (value) =>
        "value" in value ? Option.some({ seq, message: value.value }) : Option.none(),
      ),
    ),
  ).pipe(Effect.map((all) => all.flatMap((one) => (Option.isSome(one) ? [one.value] : []))));
  yield* Effect.forEach(arrived, ({ seq, message }) => answer(call, seq, message, options.tools), {
    concurrency: "unbounded",
    discard: true,
  });
  state = answered(
    state,
    arrived.map(({ seq }) => seq),
  );

  const exit = yield* call.readSignal(BridgeSignal, EXIT_KEY);
  if (Option.isSome(exit) && "value" in exit.value)
    return yield* finish(sandbox, id, state, options);

  const fired = yield* call.readSignal(WatchdogSignal, `w${state.watchdog}`);
  if (Option.isSome(fired)) {
    const status = yield* sandbox.status(id);
    if (status._tag === "Exited") return yield* finish(sandbox, id, state, options);
    if (status._tag === "Missing") {
      return AgentTool.text(
        "The sandbox lost this process (it was reset or replaced); its output is gone.",
        { details: details(id, state, "lost") },
      );
    }
    state = { ...state, watchdog: state.watchdog + 1 };
  }

  // A keyed task with other input is refused, so a rerun must ask for the same deadline.
  const at = yield* call.step(
    `watchdog-at-${state.watchdog}`,
    Schema.Number,
    Effect.map(Clock.currentTimeMillis, (now) => now + options.checkAfterMs),
  );
  yield* call.createTask(
    Watchdog,
    { parent: call.taskId, key: `w${state.watchdog}`, at },
    // Not owned by the call: a call cannot abort a task it owns, and an owned task left sleeping would hold the
    // call in `completing`. A watchdog that fires after the call ended finds its signal refused, and ends.
    { ownership: { kind: "conversation" }, background: true, key: `watchdog-${state.watchdog}` },
  );
  yield* call.details(details(id, state, "running"));
  return AgentTool.sleep({
    checkpoint: state,
    signals: [
      ...windowOf(state, options.window).map((seq) => BridgeSignal.key(callKey(seq))),
      BridgeSignal.key(EXIT_KEY),
      WatchdogSignal.key(`w${state.watchdog}`),
    ],
  });
});

/** Kills the run of a parked call that was aborted. */
export const cancel = Effect.fnUntraced(function* (call: AgentTool.Call) {
  const sandbox = yield* acquire(call);
  yield* sandbox.kill(runId(call.key("run")));
});

/** First run: the replies document (so the host can watch it), then the process, once per id. */
const start = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  sandbox: Handle,
  id: string,
  options: RunOptions,
) {
  const provider = yield* SandboxProvider;
  const secret = yield* BridgeSecret;
  yield* call.commit(Effect.asVoid(Replies.get(call.taskId)));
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

/** Runs one request's tool as a nested call keyed by its `seq`, and commits the reply. */
const answer = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  seq: number,
  message: BridgeMessage,
  tools: ReadonlySet<string>,
) {
  const key = callKey(seq);
  let reply: Reply;
  if (message._tag !== "Call") reply = { error: "Not a tool call" };
  else if (!tools.has(message.tool)) reply = { error: `No tool ${message.tool} for this process` };
  else {
    const result = yield* call.executeTool(message.tool, message.args, { key });
    reply = result.isError ? { error: errorText(result) } : { ok: result.structuredOutput ?? null };
  }
  yield* call.commit(
    Effect.gen(function* () {
      const doc = yield* Replies.get(call.taskId);
      if (doc.replies[key] === undefined) doc.replies[key] = reply;
    }),
  );
});

const finish = Effect.fnUntraced(function* (
  sandbox: Handle,
  id: string,
  state: RunCheckpoint,
  options: RunOptions,
) {
  const status = yield* sandbox.status(id);
  const exitCode = status._tag === "Exited" ? status.exitCode : -1;
  const output = yield* sandbox.output(id, options.maxOutputBytes);
  return {
    output: [{ type: "text" as const, text: `${output}\n[exit code ${exitCode}]` }],
    isError: exitCode !== 0,
    details: { ...details(id, state, "exited"), exitCode },
  };
});

/** The `seq`s the run listens on: the next `size` not answered. */
const windowOf = (state: RunCheckpoint, size: number): ReadonlyArray<number> => {
  const done = new Set(state.done);
  const keys: Array<number> = [];
  for (let seq = state.next; keys.length < size; seq++) if (!done.has(seq)) keys.push(seq);
  return keys;
};

const answered = (state: RunCheckpoint, seqs: ReadonlyArray<number>): RunCheckpoint => {
  const done = new Set([...state.done, ...seqs]);
  let next = state.next;
  while (done.has(next)) done.delete(next++);
  return {
    ...state,
    next,
    done: [...done].toSorted((a, b) => a - b),
    calls: state.calls + seqs.length,
  };
};

const details = (id: string, state: RunCheckpoint, status: RunDetails["status"]): RunDetails => ({
  runId: id,
  calls: state.calls,
  status,
});

const errorText = (result: AgentTool.NestedToolExecutionResult): string => {
  const messages = result.diagnostics
    .map((diagnostic) => diagnostic.message)
    .filter((m) => m !== "");
  return messages.length > 0 ? messages.join("\n") : "The tool failed";
};
