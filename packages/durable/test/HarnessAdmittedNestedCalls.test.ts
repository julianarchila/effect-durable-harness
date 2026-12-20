// Nested calls an outside caller makes under a tool call (`Harness.executeTool`), with the call's consent
// (`ToolContext.admit`), on every backend.
//
// - The parent is `sandbox`: it admits its tools, then parks on `Done` until the key holds a value, as a call that
//   started external work does. Each case adds what it needs to that run (`before`).
// - A reopened process is a second Harness over the same storage: closing the first writes back the tasks it
//   stopped, as a deploy does.
// - A tool that waits for its abort waits on `Effect.never`, which the invocation's interruption ends.
// - The seal is in memory, so these tests see it through what follows it: a nested call the settlement aborts
//   (`stubborn`, which holds its abort and so keeps the parent settling) is aborted after the seal. "closes an
//   admission queued behind the seal" orders the Session line by hand: the parent's `afterTool` hook, the last step
//   before it settles, waits while a commit holds the line; the seal queues on the line first, the admission
//   behind it.
// - A crash kills the first Harness's storage (`HarnessSupport.killable`), so it writes nothing more.
import { assert, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as AgentTool from "../src/AgentTool.ts";
import type { NestedToolExecutionResult, ToolExecutionResult } from "../src/AgentTool.ts";
import * as Extension from "../src/Extension.ts";
import type { Conversation, NestedCallAdmission } from "../src/Harness.ts";
import * as Hook from "../src/Hook.ts";
import type { ToolHookCall } from "../src/Hook.ts";
import { TaskId } from "../src/Ids.ts";
import { LiveDoc } from "../src/Live.ts";
import type { AssistantMessage } from "../src/Message.ts";
import type { WakeReason } from "../src/Records.ts";
import * as Signal from "../src/Signal.ts";
import type { InvalidSignal } from "../src/Signal.ts";
import type { Submission } from "../src/Submission.ts";
import { fauxAssistantMessage, fauxText, fauxToolCall } from "../src/testing/FauxModel.ts";
import * as Task from "../src/Task.ts";
import { AgentStorage } from "../src/AgentStorage.ts";
import { type ChatSetup, chatSetup, openChat, waitFor } from "./ChatSupport.ts";
import { holdLine, killable, openHarness, type TestHarness } from "./HarnessSupport.ts";
import {
  type ControlledStorage,
  controlledStorage,
  describeEachBackend,
  flush,
  run,
} from "./SessionSupport.ts";

const Done = Signal.make("test.done", { version: 1, schema: Schema.Struct({}) });
const Approval = Signal.make("test.approval", {
  version: 1,
  schema: Schema.Struct({ allow: Schema.Boolean }),
});

const Parameters = Schema.Struct({ text: Schema.optionalKey(Schema.String) });
type Args = typeof Parameters.Type;
/** What the tools here fail with: their context's failures. */
type Failure = AgentTool.ExecuteToolError | InvalidSignal;
type Execute = (
  args: Args,
  api: AgentTool.Call,
) => Effect.Effect<ToolExecutionResult | AgentTool.ToolPark, Failure, AgentTool.ToolContext>;
type Extra = Omit<
  AgentTool.MakeOptions<Args, Schema.Json, Failure, AgentTool.ToolContext>,
  "description" | "parameters" | "execute"
>;

const tool = (name: string, execute: Execute, extra: Extra = {}) =>
  AgentTool.make(name, { description: name, parameters: Parameters, execute, ...extra });

const toolExtension = (agentTool: AgentTool.Any) =>
  Extension.make({ name: `tool:${agentTool.name}`, tools: [agentTool] });

let hookExtensions = 0;
const hookExtension = (hook: Hook.Any) =>
  Extension.make({ name: `hooks:${++hookExtensions}`, hooks: [hook] });

const call = (name: string, id = "c1"): AssistantMessage =>
  fauxAssistantMessage([fauxToolCall(name, {}, { id })], { stopReason: "toolUse" });

const DONE = fauxAssistantMessage([fauxText("done")]);

/** Returns `echo <text>` and counts its runs. */
const echoTool = (extra: Extra = {}) => {
  const state = { runs: 0 };
  const registration = tool(
    "echo",
    (args) =>
      Effect.sync(() => {
        state.runs++;
        return AgentTool.text(`echo ${args.text ?? ""}`);
      }),
    extra,
  );
  return { registration, state };
};

/** Waits for its abort. */
const hangTool = (started?: Deferred.Deferred<void>) =>
  tool("hang", () =>
    Effect.gen(function* () {
      if (started !== undefined) yield* Deferred.succeed(started, undefined);
      return yield* Effect.never;
    }),
  );

/** The gates of a `stubborn` call: it opens `started`, then `aborting` when its abort starts, and holds it until `release`. */
interface Stubborn {
  readonly started: Deferred.Deferred<void>;
  readonly aborting: Deferred.Deferred<void>;
  readonly release: Deferred.Deferred<void>;
}

const stubborn = (): Stubborn => ({
  started: Deferred.makeUnsafe<void>(),
  aborting: Deferred.makeUnsafe<void>(),
  release: Deferred.makeUnsafe<void>(),
});

/** Holds its abort until released: a call that keeps its parent settling, its abort starting after the seal. */
const stubbornTool = (gates: Stubborn) =>
  tool("stubborn", () =>
    Effect.uninterruptibleMask((restore) =>
      Deferred.succeed(gates.started, undefined).pipe(
        Effect.andThen(Effect.exit(restore(Effect.never))),
        Effect.andThen(Deferred.succeed(gates.aborting, undefined)),
        Effect.andThen(Deferred.await(gates.release)),
        Effect.as(AgentTool.text("stubborn")),
      ),
    ),
  );

/** Starts a `stubborn` call without waiting, and returns once it runs. */
const leaveStubborn = (api: AgentTool.Call, gates: Stubborn) =>
  api
    .executeTool("stubborn", {}, { key: "st", wait: false })
    .pipe(Effect.andThen(Deferred.await(gates.started)));

/** Ends the parent's run at once with `finished`. */
const finishAtOnce = () => Effect.succeed(AgentTool.text("finished"));

const Work = Schema.Struct({ phase: Schema.Literal("work") });

/** A task that works until `release`. */
const worker = (release: Deferred.Deferred<void>) =>
  Task.make({
    name: "test.worker",
    version: 1,
    input: Schema.Null,
    checkpoint: Work,
    result: Schema.Null,
    initial: () => ({ phase: "work" }),
    phases: {
      work: (_task, runtime) =>
        Deferred.await(release).pipe(Effect.andThen(runtime.complete(null))),
    },
    abort: (_task, runtime) => runtime.aborted,
  });

/** What one run of `sandbox` saw. */
interface SandboxRun {
  readonly wake: WakeReason | undefined;
}

interface SandboxOptions {
  /** Default `sandbox`. */
  readonly name?: string | undefined;
  readonly admits?: ReadonlyArray<string> | undefined;
  /** Runs after `admit`, before the park, with the run's index. */
  readonly before?:
    | ((api: AgentTool.Call, run: number) => Effect.Effect<void, Failure>)
    | undefined;
  /** What the run ends with instead of parking, given the run's index; parks when `undefined`. */
  readonly end?:
    | ((
        api: AgentTool.Call,
        run: number,
      ) => Effect.Effect<ToolExecutionResult | AgentTool.ToolPark | undefined, Failure>)
    | undefined;
  readonly extra?: Extra | undefined;
}

/**
 * The parent: admits `admits` (unless it is empty), then parks on `Done` until the key holds a value, and
 * answers `finished`.
 */
const sandboxTool = (runs: Array<SandboxRun>, options: SandboxOptions = {}) =>
  tool(
    options.name ?? "sandbox",
    (_args, api) =>
      Effect.gen(function* () {
        const index = runs.length;
        runs.push({ wake: api.wake });
        const admits = options.admits ?? ["echo"];
        if (admits.length > 0) yield* api.admit({ tools: admits });
        if (options.before !== undefined) yield* options.before(api, index);
        if (options.end !== undefined) {
          const ended = yield* options.end(api, index);
          if (ended !== undefined) return ended;
        }
        const state = Option.getOrUndefined(yield* api.readSignal(Done, "done"));
        if (state !== undefined && "value" in state) return AgentTool.text("finished");
        return AgentTool.sleep({ signals: [Done.key("done")] });
      }),
    options.extra,
  );

/** A Harness over `storage` that schedules at once. */
const open = (
  storage: ControlledStorage,
  setup: ChatSetup,
  tools: ReadonlyArray<AgentTool.Any>,
  hooks: ReadonlyArray<Hook.Any> = [],
  extensions: ReadonlyArray<Extension.Any> = [],
) =>
  Effect.gen(function* () {
    const opened = yield* openChat(storage, setup, {
      extensions: [...tools.map(toolExtension), ...hooks.map(hookExtension), ...extensions],
    });
    yield* opened.harness.harness.resume;
    return opened;
  });

/** The task of the root's first tool slot, once it is `status`. */
const slotTask = (
  h: TestHarness,
  root: Conversation,
  status: "sleeping" | "running" | "completing" | "terminal" = "sleeping",
) =>
  Effect.gen(function* () {
    let id: TaskId | undefined;
    yield* waitFor(
      Effect.gen(function* () {
        id ??= Option.getOrUndefined(yield* h.session.snapshot(LiveDoc, root.id))?.tools?.[0]
          ?.taskId;
        if (id === undefined) return false;
        return Option.getOrUndefined(yield* h.harness.getTask(id))?.state.status === status;
      }),
    );
    return id!;
  });

const statusOf = (h: TestHarness, id: TaskId) =>
  Effect.map(h.harness.getTask(id), (found) => Option.getOrUndefined(found)?.state.status);

const outcomeOf = (h: TestHarness, id: TaskId) =>
  Effect.map(h.harness.getTask(id), (found) => {
    const record = Option.getOrUndefined(found);
    return record?.state.status === "terminal" ? record.state.outcome.status : undefined;
  });

/** Runs `effect` to its end while the `TestClock` advances. */
const finished = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.gen(function* () {
    const fiber = yield* Effect.forkChild(effect, { startImmediately: true });
    yield* waitFor(Effect.sync(() => fiber.pollUnsafe() !== undefined));
    return yield* Fiber.join(fiber);
  });

const settle = (submission: Submission) => finished(submission.await);

/** Whether the Session needs no process now: nothing runs and no sleep is due. */
const inactive = (h: TestHarness) =>
  waitFor(
    Effect.gen(function* () {
      const now = yield* Clock.currentTimeMillis;
      const wake = yield* h.harness.wake;
      const next = Option.getOrUndefined(wake.nextWakeAt);
      return !wake.activeWork && (next === undefined || next > now);
    }),
  );

/** The admitted handle; fails the test for any other decision. */
const admitted = (decision: NestedCallAdmission) => {
  if (decision._tag !== "Admitted") return assert.fail(`expected Admitted, got ${decision._tag}`);
  return decision.call;
};

const textOf = (result: NestedToolExecutionResult): Schema.Json | undefined =>
  result.structuredOutput;

const liveOf = (h: TestHarness, root: Conversation) =>
  Effect.map(h.session.snapshot(LiveDoc, root.id), Option.getOrUndefined);

describeEachBackend("nested calls admitted from outside", (backend) => {
  it.effect(
    "runs an admitted call under a parked parent, which stays parked and holds no invocation",
    () =>
      run(backend)(
        Effect.gen(function* () {
          const setup = chatSetup();
          const runs: Array<SandboxRun> = [];
          const echo = echoTool();
          setup.faux.setResponses([call("sandbox"), DONE]);
          const { harness, root } = yield* open(yield* controlledStorage, setup, [
            sandboxTool(runs),
            echo.registration,
          ]);
          const submission = yield* root.submit({ type: "input", content: "go" });
          const parent = yield* slotTask(harness, root);
          yield* inactive(harness);
          const nested = admitted(
            yield* harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "k1" }),
          );
          const result = yield* finished(nested.result);
          assert.deepStrictEqual(result, {
            taskId: nested.taskId,
            structuredOutput: "echo a",
            isError: false,
            diagnostics: [],
            durationMs: result.durationMs!,
          });
          // The parent never woke: one run, still parked, and nothing needs the process.
          assert.lengthOf(runs, 1);
          assert.strictEqual(yield* statusOf(harness, parent), "sleeping");
          yield* inactive(harness);
          const child = Option.getOrThrow(yield* harness.harness.getTask(nested.taskId));
          assert.strictEqual(child.owner, parent);
          assert.deepStrictEqual(child.input, {
            kind: "nested",
            parent,
            parentCallId: "c1",
            key: "k1",
            call: { type: "toolCall", id: "c1/k1", name: "echo", arguments: { text: "a" } },
          });
          // An unsafe parent never resumes, so its calls are abandoned on restart, as its own calls are.
          assert.strictEqual(child.abandonOnRestart, true);

          yield* harness.harness.signal(parent, Done, "done", {});
          assert.strictEqual((yield* settle(submission)).status, "done");
          assert.strictEqual(yield* outcomeOf(harness, parent), "completed");
          assert.deepStrictEqual(yield* liveOf(harness, root), {});
          yield* harness.close;
        }),
      ),
  );

  it.effect("admits while the parent runs after a wake, and before its first park", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const runs: Array<SandboxRun> = [];
        const echo = echoTool();
        const running = [Deferred.makeUnsafe<TaskId>(), Deferred.makeUnsafe<TaskId>()];
        const release = [Deferred.makeUnsafe<void>(), Deferred.makeUnsafe<void>()];
        // The first run holds before it parks; the woken run holds before it parks again.
        const sandbox = sandboxTool(runs, {
          before: (api, index) =>
            index < 2
              ? Deferred.succeed(running[index]!, api.taskId).pipe(
                  Effect.andThen(Deferred.await(release[index]!)),
                )
              : Effect.void,
          end: (api, index) =>
            Effect.gen(function* () {
              if (index === 0) {
                return AgentTool.sleep({ until: (yield* Clock.currentTimeMillis) + 100 });
              }
              return undefined;
            }),
        });
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(yield* controlledStorage, setup, [
          sandbox,
          echo.registration,
        ]);
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* finished(Deferred.await(running[0]!));
        assert.strictEqual(yield* statusOf(harness, parent), "running");
        const first = admitted(
          yield* harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "before" }),
        );
        assert.strictEqual(textOf(yield* finished(first.result)), "echo a");
        yield* Deferred.succeed(release[0]!, undefined);
        // The time park wakes the call; it runs again, a periodic check.
        yield* finished(Deferred.await(running[1]!));
        assert.strictEqual(yield* statusOf(harness, parent), "running");
        const second = admitted(
          yield* harness.harness.executeTool(parent, "echo", { text: "b" }, { key: "woken" }),
        );
        assert.strictEqual(textOf(yield* finished(second.result)), "echo b");
        yield* Deferred.succeed(release[1]!, undefined);
        yield* slotTask(harness, root);
        yield* harness.harness.signal(parent, Done, "done", {});
        assert.strictEqual((yield* settle(submission)).status, "done");
        assert.strictEqual(echo.state.runs, 2);
        assert.lengthOf(runs, 3);
        yield* harness.close;
      }),
    ),
  );

  it.effect(
    "refuses a parent that admitted nothing or not the tool, and closes one that ended or is no tool call",
    () =>
      run(backend)(
        Effect.gen(function* () {
          const setup = chatSetup();
          const echo = echoTool();
          setup.faux.setResponses([call("sandbox"), call("quiet", "c2"), DONE]);
          const { harness, root } = yield* open(yield* controlledStorage, setup, [
            sandboxTool([]),
            sandboxTool([], { name: "quiet", admits: [] }),
            echo.registration,
            hangTool(),
          ]);
          const submission = yield* root.submit({ type: "input", content: "go" });
          const parent = yield* slotTask(harness, root);
          assert.deepStrictEqual(
            yield* harness.harness.executeTool(parent, "hang", {}, { key: "k" }),
            { _tag: "Refused", admitted: ["echo"] },
          );
          assert.deepStrictEqual(
            yield* harness.harness.executeTool(TaskId.make(999_999), "echo", {}, { key: "k" }),
            { _tag: "NotFound" },
          );
          // The generation task that issued the call is live, and no tool call.
          const generation = (yield* harness.harness.inspect).tasks.find(
            (task) => task.record.kind === "core.generation",
          );
          assert.deepStrictEqual(
            yield* harness.harness.executeTool(generation!.record.id, "echo", {}, { key: "k" }),
            { _tag: "Closed" },
          );
          // The key is checked first: a positional key is for the parent's own calls.
          const invalid = yield* Effect.flip(
            harness.harness.executeTool(parent, "echo", {}, { key: "1" }),
          );
          assert.strictEqual(invalid._tag, "InvalidNestedCall");

          yield* harness.harness.signal(parent, Done, "done", {});
          const quiet = yield* waitFor(
            Effect.map(
              harness.session.snapshot(LiveDoc, root.id),
              (live) =>
                Option.getOrUndefined(live)?.tools?.find((slot) => slot.callId === "c2")?.taskId !==
                undefined,
            ),
          ).pipe(
            Effect.andThen(harness.session.snapshot(LiveDoc, root.id)),
            Effect.map(
              (live) =>
                Option.getOrUndefined(live)!.tools!.find((slot) => slot.callId === "c2")!.taskId!,
            ),
          );
          yield* waitFor(Effect.map(statusOf(harness, quiet), (status) => status === "sleeping"));
          assert.deepStrictEqual(
            yield* harness.harness.executeTool(quiet, "echo", {}, { key: "k" }),
            { _tag: "Refused", admitted: [] },
          );
          assert.strictEqual(yield* outcomeOf(harness, parent), "completed");
          assert.deepStrictEqual(
            yield* harness.harness.executeTool(parent, "echo", {}, { key: "k" }),
            { _tag: "Closed" },
          );
          yield* harness.harness.signal(quiet, Done, "done", {});
          assert.strictEqual((yield* settle(submission)).status, "done");
          assert.strictEqual(echo.state.runs, 0);
          yield* harness.close;
        }),
      ),
  );

  it.effect("closes an abort-marked parent", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const holding = Deferred.makeUnsafe<TaskId>();
        const marked = Deferred.makeUnsafe<void>();
        // The run holds uninterruptibly after its abort mark, so the mark is all the admission sees.
        const sandbox = sandboxTool([], {
          before: (api) =>
            Effect.uninterruptible(
              Deferred.succeed(holding, api.taskId).pipe(Effect.andThen(Deferred.await(marked))),
            ),
        });
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(yield* controlledStorage, setup, [
          sandbox,
          echoTool().registration,
        ]);
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* finished(Deferred.await(holding));
        yield* harness.kernel.commitWith((tx) =>
          Effect.gen(function* () {
            const record = Option.getOrThrow(yield* tx.service.task(parent));
            yield* tx.setTask({ ...record, abortRequested: true });
          }),
        );
        assert.deepStrictEqual(
          yield* harness.harness.executeTool(parent, "echo", {}, { key: "k" }),
          { _tag: "Closed" },
        );
        yield* Deferred.succeed(marked, undefined);
        yield* settle(submission);
        assert.strictEqual(yield* outcomeOf(harness, parent), "aborted");
        yield* harness.close;
      }),
    ),
  );

  it.effect("returns the same call for the same key, tool and arguments, and refuses others", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const runs: Array<SandboxRun> = [];
        const echo = echoTool();
        let reattached: NestedToolExecutionResult | undefined;
        // Once woken, the parent reads the admitted call through its own `executeTool`.
        const sandbox = sandboxTool(runs, {
          end: (api, index) =>
            index === 0
              ? Effect.succeed(undefined)
              : Effect.map(api.executeTool("echo", { text: "a" }, { key: "k1" }), (result) => {
                  reattached = result;
                  return AgentTool.text("finished");
                }),
        });
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(yield* controlledStorage, setup, [
          sandbox,
          echo.registration,
        ]);
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* slotTask(harness, root);
        const first = admitted(
          yield* harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "k1" }),
        );
        const again = admitted(
          yield* harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "k1" }),
        );
        assert.strictEqual(again.taskId, first.taskId);
        const result = yield* finished(first.result);
        // Also once it finished.
        const later = admitted(
          yield* harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "k1" }),
        );
        assert.strictEqual(later.taskId, first.taskId);
        assert.deepStrictEqual(yield* finished(later.result), result);
        assert.deepStrictEqual(yield* finished(again.result), result);
        const other = yield* Effect.flip(
          harness.harness.executeTool(parent, "echo", { text: "b" }, { key: "k1" }),
        );
        assert.strictEqual(other._tag, "InvalidNestedCall");
        assert.strictEqual(echo.state.runs, 1);

        yield* harness.harness.signal(parent, Done, "done", {});
        assert.strictEqual((yield* settle(submission)).status, "done");
        // The parent's own call with the key found the admitted one and ran nothing.
        assert.deepStrictEqual(reattached, result);
        assert.strictEqual(echo.state.runs, 1);
        yield* harness.close;
      }),
    ),
  );

  it.effect("keeps admit idempotent across runs and refuses another set, and admit in cancel", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const runs: Array<SandboxRun> = [];
        const errors: Array<string> = [];
        const record = (effect: Effect.Effect<void, Failure>) =>
          Effect.catch(effect, (error) =>
            Effect.sync(() => {
              errors.push(error._tag);
            }),
          );
        // The woken run declares the same set in another order with a duplicate, then another set.
        const sandbox = sandboxTool(runs, {
          admits: ["echo", "hang"],
          before: (api) =>
            api.wake === undefined
              ? Effect.void
              : Effect.gen(function* () {
                  yield* api.admit({ tools: ["hang", "echo", "hang"] });
                  yield* record(api.admit({ tools: ["echo"] }));
                }),
          extra: {
            cancel: (_args, api) => record(api.admit({ tools: ["echo", "hang"] })),
          },
        });
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(yield* controlledStorage, setup, [
          sandbox,
          echoTool().registration,
          hangTool(),
        ]);
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* slotTask(harness, root);
        yield* harness.harness.signal(parent, Done, "done", {});
        assert.strictEqual((yield* settle(submission)).status, "done");
        assert.deepStrictEqual(errors, ["InvalidNestedCall"]);

        // A parked call aborted runs `cancel`, where `admit` is refused.
        setup.faux.setResponses([call("sandbox", "c2"), DONE]);
        const second = yield* root.submit({ type: "input", content: "again" });
        let parked: TaskId | undefined;
        yield* waitFor(
          Effect.gen(function* () {
            const live = Option.getOrUndefined(yield* harness.session.snapshot(LiveDoc, root.id));
            parked = live?.tools?.find((slot) => slot.callId === "c2")?.taskId;
            return parked !== undefined && (yield* statusOf(harness, parked)) === "sleeping";
          }),
        );
        yield* finished(harness.harness.abortTask(parked!));
        yield* settle(second);
        assert.deepStrictEqual(errors, ["InvalidNestedCall", "InvalidNestedCall"]);
        yield* harness.close;
      }),
    ),
  );

  it.effect("runs the hooks with call.parent and shows the slot as for the parent's own call", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const echo = echoTool();
        const seen: Array<ToolHookCall["parent"]> = [];
        const hooks = Hook.tool({
          beforeTool: (hookCall) =>
            Effect.sync(() => {
              if (hookCall.name === "hang") seen.push(hookCall.parent);
              return undefined;
            }),
          afterTool: (hookCall, result) =>
            Effect.succeed(
              hookCall.name === "echo" ? { ...result, output: [fauxText("rewritten")] } : undefined,
            ),
        });
        const started = Deferred.makeUnsafe<void>();
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(
          yield* controlledStorage,
          setup,
          [sandboxTool([], { admits: ["echo", "hang"] }), echo.registration, hangTool(started)],
          [hooks],
        );
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* slotTask(harness, root);
        const hung = admitted(yield* harness.harness.executeTool(parent, "hang", {}, { key: "h" }));
        yield* finished(Deferred.await(started));
        assert.deepStrictEqual(seen, [{ taskId: parent, callId: "c1" }]);
        // The slot the parent's own `executeTool` makes: same fields, below the parent's.
        assert.deepStrictEqual((yield* liveOf(harness, root))?.nestedTools, [
          {
            callId: "c1/h",
            parentCallId: "c1",
            parentTaskId: parent,
            name: "hang",
            taskId: hung.taskId,
            arguments: {},
            status: "running",
          },
        ]);
        const echoed = admitted(
          yield* harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "e" }),
        );
        assert.strictEqual(textOf(yield* finished(echoed.result)), "rewritten");

        // The parent ends with the call in flight: it is aborted, the host's wait returns its result, and
        // the slots leave `core.live`.
        const waiting = yield* Effect.forkChild(hung.result, { startImmediately: true });
        yield* harness.harness.signal(parent, Done, "done", {});
        assert.strictEqual((yield* settle(submission)).status, "done");
        const result = yield* finished(Fiber.join(waiting));
        assert.isTrue(result.isError);
        assert.strictEqual(yield* outcomeOf(harness, hung.taskId), "aborted");
        assert.deepStrictEqual(yield* liveOf(harness, root), {});
        yield* harness.close;
      }),
    ),
  );

  it.effect(
    "aborts admitted calls with a parent aborted while parked, or with its conversation",
    () =>
      run(backend)(
        Effect.gen(function* () {
          for (const how of ["task", "conversation"] as const) {
            const setup = chatSetup();
            const started = Deferred.makeUnsafe<void>();
            setup.faux.setResponses([call("sandbox"), DONE]);
            const { harness, root } = yield* open(yield* controlledStorage, setup, [
              sandboxTool([], { admits: ["hang"] }),
              hangTool(started),
            ]);
            const submission = yield* root.submit({ type: "input", content: "go" });
            const parent = yield* slotTask(harness, root);
            const hung = admitted(
              yield* harness.harness.executeTool(parent, "hang", {}, { key: "h" }),
            );
            yield* finished(Deferred.await(started));
            const waiting = yield* Effect.forkChild(hung.result, { startImmediately: true });
            if (how === "task") yield* finished(harness.harness.abortTask(parent));
            else yield* finished(root.abort());
            yield* settle(submission);
            const result = yield* finished(Fiber.join(waiting));
            assert.isTrue(result.isError, how);
            assert.strictEqual(yield* outcomeOf(harness, hung.taskId), "aborted", how);
            assert.strictEqual(yield* outcomeOf(harness, parent), "aborted", how);
            // A conversation abort leaves its run's failure; the slots are gone either way.
            const live = yield* liveOf(harness, root);
            assert.isUndefined(live?.tools, how);
            assert.isUndefined(live?.nestedTools, how);
            assert.deepStrictEqual(
              yield* harness.harness.executeTool(parent, "hang", {}, { key: "h2" }),
              { _tag: "Closed" },
            );
            yield* harness.close;
          }
        }),
      ),
  );

  it.effect(
    "parks an admitted call at its gate without waking the parent or holding an invocation",
    () =>
      run(backend)(
        Effect.gen(function* () {
          const setup = chatSetup();
          const runs: Array<SandboxRun> = [];
          const echo = echoTool();
          const gate = Hook.tool({
            beforeTool: (gated, api) =>
              Effect.gen(function* () {
                if (gated.parent === undefined) return undefined;
                const state = Option.getOrUndefined(yield* api.readSignal(Approval, "ok"));
                if (state === undefined) return { sleep: { signals: [Approval.key("ok")] } };
                return "value" in state && state.value.allow ? undefined : { block: "denied" };
              }),
          });
          setup.faux.setResponses([call("sandbox"), DONE]);
          const { harness, root } = yield* open(
            yield* controlledStorage,
            setup,
            [sandboxTool(runs), echo.registration],
            [gate],
          );
          const submission = yield* root.submit({ type: "input", content: "go" });
          const parent = yield* slotTask(harness, root);
          const nested = admitted(
            yield* harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "k" }),
          );
          const waiting = yield* Effect.forkChild(nested.result, { startImmediately: true });
          yield* waitFor(
            Effect.map(statusOf(harness, nested.taskId), (status) => status === "sleeping"),
          );
          yield* inactive(harness);
          assert.strictEqual(yield* statusOf(harness, parent), "sleeping");
          assert.strictEqual(
            yield* harness.harness.signal(nested.taskId, Approval, "ok", { allow: true }),
            "delivered",
          );
          assert.strictEqual(textOf(yield* finished(Fiber.join(waiting))), "echo a");
          assert.strictEqual(yield* statusOf(harness, parent), "sleeping");
          assert.lengthOf(runs, 1);
          yield* inactive(harness);
          yield* harness.harness.signal(parent, Done, "done", {});
          assert.strictEqual((yield* settle(submission)).status, "done");
          yield* harness.close;
        }),
      ),
  );

  it.effect("follows the call's replay policy across a reopen while the parent stays parked", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const runs: Array<SandboxRun> = [];
        const echo = echoTool({ replay: "safe" });
        const slow = { runs: 0 };
        const blocked = Deferred.makeUnsafe<void>();
        // Waits for its abort on its first run, and answers on every later one.
        const slowTool = tool(
          "slow",
          () =>
            Effect.gen(function* () {
              slow.runs++;
              if (slow.runs === 1) {
                yield* Deferred.succeed(blocked, undefined);
                return yield* Effect.never;
              }
              return AgentTool.text("slow done");
            }),
          { replay: "safe" },
        );
        const tools = [
          sandboxTool(runs, { admits: ["echo", "slow"] }),
          echo.registration,
          slowTool,
        ];
        setup.faux.setResponses([call("sandbox"), DONE]);
        const storage = yield* controlledStorage;
        const first = yield* open(storage, setup, tools);
        const submissionId = (yield* first.root.submit({ type: "input", content: "go" })).id;
        const parent = yield* slotTask(first.harness, first.root);
        const done = admitted(
          yield* first.harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "e" }),
        );
        const echoed = yield* finished(done.result);
        const inFlight = admitted(
          yield* first.harness.harness.executeTool(parent, "slow", {}, { key: "s" }),
        );
        yield* finished(Deferred.await(blocked));
        yield* first.harness.close;

        const second = yield* open(yield* controlledStorage, setup, tools);
        // The parked parent keeps its calls; the replay-safe one runs again.
        const again = admitted(
          yield* second.harness.harness.executeTool(parent, "slow", {}, { key: "s" }),
        );
        assert.strictEqual(again.taskId, inFlight.taskId);
        assert.strictEqual(textOf(yield* finished(again.result)), "slow done");
        assert.strictEqual(slow.runs, 2);
        const repeated = admitted(
          yield* second.harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "e" }),
        );
        assert.strictEqual(repeated.taskId, done.taskId);
        assert.deepStrictEqual(yield* finished(repeated.result), echoed);
        assert.strictEqual(echo.state.runs, 1);
        assert.lengthOf(runs, 1);
        assert.strictEqual(yield* statusOf(second.harness, parent), "sleeping");
        yield* inactive(second.harness);

        yield* second.harness.harness.signal(parent, Done, "done", {});
        const submission = Option.getOrThrow(
          yield* second.harness.harness.submission(submissionId),
        );
        assert.strictEqual((yield* settle(submission)).status, "done");
        yield* second.harness.close;
      }),
    ),
  );

  it.effect("closes an admission queued behind the seal on the line", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const settling = Deferred.makeUnsafe<TaskId>();
        const go = Deferred.makeUnsafe<void>();
        // The parent finishes at once; its `afterTool`, right before it settles, holds until released.
        const holdAfter = Hook.tool({
          afterTool: (hookCall, _result, context) =>
            hookCall.name === "sandbox"
              ? Deferred.succeed(settling, context.taskId).pipe(
                  Effect.andThen(Deferred.await(go)),
                  Effect.as(undefined),
                )
              : Effect.succeed(undefined),
        });
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(
          yield* controlledStorage,
          setup,
          [sandboxTool([], { admits: ["hang"], end: finishAtOnce }), hangTool()],
          [holdAfter],
        );
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* finished(Deferred.await(settling));
        // The seal takes its place on the held line first; the admission queues behind it.
        const line = yield* holdLine(harness);
        yield* line.entered;
        yield* Deferred.succeed(go, undefined);
        yield* flush;
        const admission = yield* Effect.forkChild(
          harness.harness.executeTool(parent, "hang", {}, { key: "late" }),
          { startImmediately: true },
        );
        yield* flush;
        yield* line.release;
        // Without the seal the parent's scan, ahead on the line, would miss the call this admission makes.
        assert.deepStrictEqual(yield* finished(Fiber.join(admission)), { _tag: "Closed" });
        assert.strictEqual((yield* settle(submission)).status, "done");
        assert.strictEqual(yield* outcomeOf(harness, parent), "completed");
        assert.deepStrictEqual(yield* liveOf(harness, root), {});
        yield* harness.close;
      }),
    ),
  );

  it.effect("closes admissions once the parent sealed, while it still settles", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const gates = stubborn();
        const ending = Deferred.makeUnsafe<TaskId>();
        // The parent leaves a call running that holds its abort until released, so it stays `running` while it
        // settles, after the seal.
        const sandbox = sandboxTool([], {
          admits: ["echo"],
          end: (api) =>
            leaveStubborn(api, gates).pipe(
              Effect.andThen(Deferred.succeed(ending, api.taskId)),
              Effect.as(AgentTool.text("finished")),
            ),
        });
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(yield* controlledStorage, setup, [
          sandbox,
          echoTool().registration,
          stubbornTool(gates),
        ]);
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* finished(Deferred.await(ending));
        yield* finished(Deferred.await(gates.aborting));
        assert.strictEqual(yield* statusOf(harness, parent), "running");
        assert.deepStrictEqual(
          yield* harness.harness.executeTool(parent, "echo", {}, { key: "late" }),
          { _tag: "Closed" },
        );
        yield* Deferred.succeed(gates.release, undefined);
        assert.strictEqual((yield* settle(submission)).status, "done");
        assert.strictEqual(yield* outcomeOf(harness, parent), "completed");
        yield* harness.close;
      }),
    ),
  );

  it.effect("ends every call admitted around the parent's settlement, at any yield point", () =>
    run(backend)(
      Effect.gen(function* () {
        const decisions = { Admitted: 0, Closed: 0 };
        for (let yields = 0; yields < 40; yields++) {
          const setup = chatSetup();
          const returning = Deferred.makeUnsafe<TaskId>();
          const go = Deferred.makeUnsafe<void>();
          setup.faux.setResponses([call("sandbox"), DONE]);
          const { harness, root } = yield* open(yield* controlledStorage, setup, [
            sandboxTool([], {
              admits: ["hang"],
              end: (api) =>
                Deferred.succeed(returning, api.taskId).pipe(
                  Effect.andThen(Deferred.await(go)),
                  Effect.as(AgentTool.text("finished")),
                ),
            }),
            hangTool(),
          ]);
          const submission = yield* root.submit({ type: "input", content: "go" });
          const parent = yield* finished(Deferred.await(returning));
          yield* Deferred.succeed(go, undefined);
          for (let step = 0; step < yields; step++) yield* Effect.yieldNow;
          const decision = yield* finished(
            harness.harness.executeTool(parent, "hang", {}, { key: "late" }),
          );
          assert.strictEqual((yield* settle(submission)).status, "done", `yields ${yields}`);
          assert.strictEqual(yield* outcomeOf(harness, parent), "completed", `yields ${yields}`);
          if (decision._tag === "Admitted") {
            decisions.Admitted++;
            assert.strictEqual(
              yield* outcomeOf(harness, decision.call.taskId),
              "aborted",
              `yields ${yields}`,
            );
          } else {
            assert.strictEqual(decision._tag, "Closed", `yields ${yields}`);
            decisions.Closed++;
          }
          assert.deepStrictEqual(yield* liveOf(harness, root), {}, `yields ${yields}`);
          yield* harness.close;
        }
        // The sweep reaches both sides of the seal.
        assert.isAbove(decisions.Admitted, 0);
        assert.isAbove(decisions.Closed, 0);
      }),
    ),
  );

  it.effect("settles a parent whose host keeps admitting, answering Closed once it sealed", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const returning = Deferred.makeUnsafe<TaskId>();
        const go = Deferred.makeUnsafe<void>();
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(yield* controlledStorage, setup, [
          sandboxTool([], {
            admits: ["hang"],
            end: (api) =>
              Deferred.succeed(returning, api.taskId).pipe(
                Effect.andThen(Deferred.await(go)),
                Effect.as(AgentTool.text("finished")),
              ),
          }),
          hangTool(),
        ]);
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* finished(Deferred.await(returning));
        const decisions: Array<NestedCallAdmission> = [];
        // One admission after another, each with a new key, as fast as the host can; the parent returns its
        // result right after the first.
        let attempts = 0;
        while ((yield* statusOf(harness, parent)) !== "terminal") {
          attempts++;
          assert.isBelow(attempts, 200, "the parent never settled");
          decisions.push(
            yield* harness.harness.executeTool(parent, "hang", {}, { key: `k${attempts}` }),
          );
          if (attempts === 1) yield* Deferred.succeed(go, undefined);
        }
        assert.strictEqual(decisions[0]?._tag, "Admitted");
        assert.strictEqual(decisions.at(-1)?._tag, "Closed");
        for (const decision of decisions) {
          if (decision._tag === "Admitted") {
            assert.strictEqual(yield* outcomeOf(harness, decision.call.taskId), "aborted");
          }
        }
        assert.strictEqual((yield* settle(submission)).status, "done");
        assert.strictEqual(yield* outcomeOf(harness, parent), "completed");
        yield* harness.close;
      }),
    ),
  );

  it.effect("admits again after a crash cut off a settlement and the call ran again", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const inner = yield* AgentStorage;
        const runs: Array<SandboxRun> = [];
        const gates = stubborn();
        const rerunning = Deferred.makeUnsafe<void>();
        const proceed = Deferred.makeUnsafe<void>();
        const echo = echoTool();
        // The first run leaves a stubborn call behind and finishes, so its settlement seals and then waits on
        // the abort; the rerun holds while it runs, then parks.
        const tools = [
          sandboxTool(runs, {
            before: (_api, index) =>
              index === 1
                ? Deferred.succeed(rerunning, undefined).pipe(
                    Effect.andThen(Deferred.await(proceed)),
                  )
                : Effect.void,
            end: (api, index) =>
              index === 0
                ? leaveStubborn(api, gates).pipe(Effect.as(AgentTool.text("finished")))
                : Effect.succeed(undefined),
            extra: { replay: "safe" },
          }),
          echo.registration,
          stubbornTool(gates),
        ];
        setup.faux.setResponses([call("sandbox"), DONE]);
        const crashable = yield* killable(inner);
        const first = yield* open(crashable.storage, setup, tools);
        const submissionId = (yield* first.root.submit({ type: "input", content: "go" })).id;
        const parent = yield* slotTask(first.harness, first.root, "running");
        yield* finished(Deferred.await(gates.aborting));
        yield* crashable.kill;
        yield* Deferred.succeed(gates.release, undefined);
        yield* first.harness.close;

        const second = yield* open((yield* killable(inner)).storage, setup, tools);
        // The rerun admits while it runs, as it did before its first settlement.
        yield* finished(Deferred.await(rerunning));
        assert.strictEqual(yield* statusOf(second.harness, parent), "running");
        const nested = admitted(
          yield* second.harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "k" }),
        );
        assert.strictEqual(textOf(yield* finished(nested.result)), "echo a");
        yield* Deferred.succeed(proceed, undefined);
        yield* slotTask(second.harness, second.root);
        assert.lengthOf(runs, 2);
        yield* second.harness.harness.signal(parent, Done, "done", {});
        const submission = Option.getOrThrow(
          yield* second.harness.harness.submission(submissionId),
        );
        assert.strictEqual((yield* settle(submission)).status, "done");
        yield* second.harness.close;
      }),
    ),
  );

  it.effect("admits while the rerun of a settlement a close cut off starts, and never closes", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const runs: Array<SandboxRun> = [];
        const gates = stubborn();
        const rerunning = Deferred.makeUnsafe<void>();
        const proceed = Deferred.makeUnsafe<void>();
        // The first run settles with a stubborn call left, so a close cuts its settlement off after the seal; the
        // rerun holds while it runs, then parks.
        const tools = [
          sandboxTool(runs, {
            before: (_api, index) =>
              index === 1
                ? Deferred.succeed(rerunning, undefined).pipe(
                    Effect.andThen(Deferred.await(proceed)),
                  )
                : Effect.void,
            end: (api, index) =>
              index === 0
                ? leaveStubborn(api, gates).pipe(Effect.as(AgentTool.text("finished")))
                : Effect.succeed(undefined),
            extra: { replay: "safe" },
          }),
          echoTool().registration,
          stubbornTool(gates),
        ];
        setup.faux.setResponses([call("sandbox"), DONE]);
        const storage = yield* controlledStorage;
        const first = yield* open(storage, setup, tools);
        const submissionId = (yield* first.root.submit({ type: "input", content: "go" })).id;
        const parent = yield* slotTask(first.harness, first.root, "running");
        yield* finished(Deferred.await(gates.aborting));
        const closing = yield* Effect.forkChild(first.harness.close, { startImmediately: true });
        yield* Deferred.succeed(gates.release, undefined);
        yield* finished(Fiber.join(closing));

        // Opened without `resume`: each admission enables scheduling, as a host's request after a restart does.
        const second = yield* openChat(storage, setup, { extensions: tools.map(toolExtension) });
        const seen: Array<string> = [];
        let attempts = 0;
        while (!(yield* Deferred.isDone(rerunning))) {
          attempts++;
          assert.isBelow(attempts, 200, "the rerun never started");
          const decision = yield* second.harness.harness.executeTool(
            parent,
            "echo",
            { text: "a" },
            { key: `k${attempts}` },
          );
          seen.push(`${decision._tag}:${yield* statusOf(second.harness, parent)}`);
          yield* Effect.yieldNow;
        }
        const running = admitted(
          yield* second.harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "last" }),
        );
        seen.push(`Admitted:${yield* statusOf(second.harness, parent)}`);
        assert.deepStrictEqual(
          seen.filter((entry) => !entry.startsWith("Admitted:")),
          [],
          seen.join(", "),
        );
        assert.include(seen, "Admitted:running");
        assert.strictEqual(textOf(yield* finished(running.result)), "echo a");
        yield* Deferred.succeed(proceed, undefined);
        yield* slotTask(second.harness, second.root);
        assert.lengthOf(runs, 2);
        yield* second.harness.harness.signal(parent, Done, "done", {});
        const submission = Option.getOrThrow(
          yield* second.harness.harness.submission(submissionId),
        );
        assert.strictEqual((yield* settle(submission)).status, "done");
        yield* second.harness.close;
      }),
    ),
  );

  it.effect("reads caller_ended for a finished call whose parent ended since", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        setup.faux.setResponses([call("sandbox"), DONE]);
        const { harness, root } = yield* open(yield* controlledStorage, setup, [
          sandboxTool([]),
          echoTool().registration,
        ]);
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* slotTask(harness, root);
        const nested = admitted(
          yield* harness.harness.executeTool(parent, "echo", { text: "a" }, { key: "k" }),
        );
        assert.strictEqual(textOf(yield* finished(nested.result)), "echo a");
        yield* harness.harness.signal(parent, Done, "done", {});
        assert.strictEqual((yield* settle(submission)).status, "done");
        // The parent's documents retired with it, and the stored result with them.
        const later = yield* finished(nested.result);
        assert.isTrue(later.isError);
        assert.deepStrictEqual(
          later.diagnostics.map((diagnostic) => diagnostic.code),
          ["caller_ended"],
        );
        yield* harness.close;
      }),
    ),
  );

  it.effect("admits under a nested call, which is a tool call too", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const outer = tool("outer", (_args, api) =>
          api.executeTool("sandbox", {}, { key: "s" }).pipe(Effect.as(AgentTool.text("outer"))),
        );
        setup.faux.setResponses([call("outer"), DONE]);
        const { harness, root } = yield* open(yield* controlledStorage, setup, [
          outer,
          sandboxTool([]),
          echoTool().registration,
        ]);
        const submission = yield* root.submit({ type: "input", content: "go" });
        let parent: TaskId | undefined;
        yield* waitFor(
          Effect.gen(function* () {
            parent = (yield* liveOf(harness, root))?.nestedTools?.[0]?.taskId;
            return parent !== undefined && (yield* statusOf(harness, parent)) === "sleeping";
          }),
        );
        const nested = admitted(
          yield* harness.harness.executeTool(parent!, "echo", { text: "a" }, { key: "k" }),
        );
        assert.strictEqual(textOf(yield* finished(nested.result)), "echo a");
        const child = Option.getOrThrow(yield* harness.harness.getTask(nested.taskId));
        assert.deepStrictEqual(child.input, {
          kind: "nested",
          parent: parent!,
          parentCallId: "c1/s",
          key: "k",
          call: { type: "toolCall", id: "c1/s/k", name: "echo", arguments: { text: "a" } },
        });
        yield* harness.harness.signal(parent!, Done, "done", {});
        assert.strictEqual((yield* settle(submission)).status, "done");
        yield* harness.close;
      }),
    ),
  );

  it.effect("closes a parent that is completing, and one stored at another version", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup();
        const release = Deferred.makeUnsafe<void>();
        const job = worker(release);
        // The first call creates a task it owns and finishes: it holds as `completing` until the task ends. The
        // second parks.
        const sandbox = sandboxTool([], {
          end: (api, index) =>
            index === 0
              ? api
                  .createTask(job, null, { ownership: { kind: "task", taskId: api.taskId } })
                  .pipe(Effect.as(AgentTool.text("finished")))
              : Effect.succeed(undefined),
        });
        setup.faux.setResponses([call("sandbox"), DONE, call("sandbox", "c2"), DONE]);
        const { harness, root } = yield* open(
          yield* controlledStorage,
          setup,
          [sandbox, echoTool().registration],
          [],
          [Extension.make({ name: "tasks", tasks: [job] })],
        );
        const submission = yield* root.submit({ type: "input", content: "go" });
        const parent = yield* slotTask(harness, root, "completing");
        assert.deepStrictEqual(
          yield* harness.harness.executeTool(parent, "echo", {}, { key: "k" }),
          { _tag: "Closed" },
        );
        yield* Deferred.succeed(release, undefined);
        assert.strictEqual((yield* settle(submission)).status, "done");

        // A parked parent whose record another version of the tool task stored.
        const second = yield* root.submit({ type: "input", content: "again" });
        let parked: TaskId | undefined;
        yield* waitFor(
          Effect.gen(function* () {
            parked = (yield* liveOf(harness, root))?.tools?.find(
              (slot) => slot.callId === "c2",
            )?.taskId;
            return parked !== undefined && (yield* statusOf(harness, parked)) === "sleeping";
          }),
        );
        const setVersion = (version: number) =>
          harness.kernel.commitWith((tx) =>
            Effect.gen(function* () {
              const record = Option.getOrThrow(yield* tx.service.task(parked!));
              yield* tx.setTask({ ...record, version });
            }),
          );
        yield* setVersion(3);
        assert.deepStrictEqual(
          yield* harness.harness.executeTool(parked!, "echo", {}, { key: "k" }),
          { _tag: "Closed" },
        );
        yield* setVersion(4);
        yield* harness.harness.signal(parked!, Done, "done", {});
        assert.strictEqual((yield* settle(second)).status, "done");
        yield* harness.close;
      }),
    ),
  );

  it.effect(
    "abandons on restart the call admitted under an unsafe parent cut off while running",
    () =>
      run(backend)(
        Effect.gen(function* () {
          const setup = chatSetup();
          const holding = Deferred.makeUnsafe<TaskId>();
          const started = Deferred.makeUnsafe<void>();
          const hung = { runs: 0 };
          const hang = tool("hang", () =>
            Effect.gen(function* () {
              hung.runs++;
              yield* Deferred.succeed(started, undefined);
              return yield* Effect.never;
            }),
          );
          // The parent runs until its invocation ends, so a close cuts it off in `execute`.
          const tools = [
            sandboxTool([], {
              admits: ["hang"],
              before: (api) =>
                Deferred.succeed(holding, api.taskId).pipe(Effect.andThen(Effect.never)),
            }),
            hang,
          ];
          setup.faux.setResponses([call("sandbox"), DONE]);
          const first = yield* open(yield* controlledStorage, setup, tools);
          const submissionId = (yield* first.root.submit({ type: "input", content: "go" })).id;
          const parent = yield* finished(Deferred.await(holding));
          const nested = admitted(
            yield* first.harness.harness.executeTool(parent, "hang", {}, { key: "h" }),
          );
          yield* finished(Deferred.await(started));
          yield* first.harness.close;

          const second = yield* open(yield* controlledStorage, setup, tools);
          const submission = Option.getOrThrow(
            yield* second.harness.harness.submission(submissionId),
          );
          assert.strictEqual((yield* settle(submission)).status, "done");
          // The parent never resumes, so neither does its call: it ends without running again.
          assert.strictEqual(yield* outcomeOf(second.harness, parent), "failed");
          assert.strictEqual(yield* outcomeOf(second.harness, nested.taskId), "aborted");
          assert.strictEqual(hung.runs, 1);
          yield* second.harness.close;
        }),
      ),
  );

  it.effect("refuses on a read-only Harness", () =>
    run(backend)(
      Effect.gen(function* () {
        const storage = yield* controlledStorage;
        const harness = yield* openHarness(storage, [], { readOnly: true });
        const error = yield* Effect.flip(
          harness.harness.executeTool(TaskId.make(1), "echo", {}, { key: "k" }),
        );
        assert.strictEqual(error._tag, "ReadOnlySession");
        yield* harness.close;
      }),
    ),
  );
});
