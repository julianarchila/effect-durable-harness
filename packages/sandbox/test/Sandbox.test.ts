import { assert, describe, it } from "@effect/vitest";
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import type { TaskId } from "@effect-durable-harness/core/Ids";
import * as Deferred from "effect/Deferred";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Signal from "@effect-durable-harness/core/Signal";
import * as Bridge from "../src/Bridge.ts";
import * as Sandbox from "../src/Sandbox.ts";
import { SandboxProvider } from "../src/SandboxProvider.ts";
import * as SandboxTools from "../src/SandboxTools.ts";
import * as MemorySandbox from "../src/testing/MemorySandbox.ts";
import {
  SecretLive,
  open,
  scriptedModel,
  storage,
  textOf,
  toolResults,
  waitFor,
} from "./support.ts";

/** How many times each tool's `execute` ran, across Harnesses. */
let runs: Record<string, number> = {};
const count = (name: string) => {
  runs[name] = (runs[name] ?? 0) + 1;
};

/** How many times `gated` got its readings: their call is over, so another Harness does not repeat it. */
let answered = 0;

const GetReadings = AgentTool.make("get_readings", {
  description: "A page of a sensor's readings.",
  parameters: Schema.Struct({ sensor: Schema.String, page: Schema.Number }),
  structuredOutput: Schema.Struct({
    values: Schema.Array(Schema.Number),
    next: Schema.NullOr(Schema.Number),
  }),
  callers: ["tools"],
  replay: "safe",
  execute: ({ page }) =>
    Effect.sync(() => {
      count("get_readings");
      const values = [page * 10 + 1, page * 10 + 2];
      return {
        output: [{ type: "text", text: "ok" }],
        structuredOutput: { values, next: page < 3 ? page + 1 : null },
      };
    }),
});

/** Not replay-safe: a second run would be a second note. */
const SaveNote = AgentTool.make("save_note", {
  description: "Saves a note.",
  parameters: Schema.Struct({ text: Schema.String }),
  structuredOutput: Schema.Struct({ id: Schema.String }),
  callers: ["tools"],
  execute: (_args, call) =>
    Effect.sync(() => {
      count("save_note");
      return {
        output: [{ type: "text", text: "saved" }],
        structuredOutput: { id: call.key("note") },
      };
    }),
});

/** What `approve` waits for: a person's answer, delivered as a signal to its own task. */
const Approval = Signal.make("test.approval", { version: 1, schema: Schema.Null });

/** Parks until approved, as a tool behind a person's approval would: the program waits on it. */
const Approve = AgentTool.make("approve", {
  description: "Waits for a person's approval.",
  parameters: Schema.Struct({}),
  callers: ["tools"],
  replay: "safe",
  execute: (_args, call) =>
    Effect.gen(function* () {
      const answer = yield* call.readSignal(Approval, "ok");
      if (Option.isSome(answer)) return AgentTool.text("approved");
      count("approve");
      return AgentTool.sleep({ checkpoint: null, signals: [Approval.key("ok")] });
    }),
});

/** Fails with a text and no `structuredOutput` schema. */
const Broken = AgentTool.make("broken", {
  description: "Always fails.",
  parameters: Schema.Struct({}),
  callers: ["tools"],
  execute: () =>
    Effect.succeed({ output: [{ type: "text" as const, text: "No such sensor" }], isError: true }),
});

/** Registered, but not one of the program's tools. */
const Hidden = AgentTool.make("hidden", {
  description: "Not for programs.",
  parameters: Schema.Struct({}),
  callers: ["tools"],
  execute: () => Effect.sync(() => (count("hidden"), AgentTool.text("secret"))),
});

/** Programs by name: what the sandbox runs for `program <name>`. */
const programs = (gate: Deferred.Deferred<void>) =>
  ({
    sum: (process) =>
      Effect.gen(function* () {
        let total = 0;
        let page: number | null = 1;
        while (page !== null) {
          // SAFETY: get_readings's structuredOutput schema.
          const result = (yield* process.callTool("get_readings", { sensor: "t1", page })) as {
            values: Array<number>;
            next: number | null;
          };
          total += result.values.reduce((a, b) => a + b, 0);
          page = result.next;
        }
        yield* process.callTool("save_note", { text: `total ${total}` });
        yield* process.print(`total=${total}\n`);
        return 0;
      }).pipe(Effect.orDie),
    gated: (process) =>
      Effect.gen(function* () {
        yield* process.callTool("get_readings", { sensor: "t1", page: 3 });
        answered++;
        yield* Deferred.await(gate);
        const note = yield* process.callTool("save_note", { text: "after the gate" });
        // SAFETY: save_note's structuredOutput schema.
        yield* process.print(`note=${(note as { id: string }).id}\n`);
        return 0;
      }).pipe(Effect.orDie),
    forbidden: (process) =>
      process.callTool("hidden", {}).pipe(
        Effect.match({
          onFailure: (error) => `refused: ${error.message}`,
          onSuccess: () => "allowed",
        }),
        Effect.flatMap((text) => process.print(text)),
        Effect.as(0),
      ),
    mistakes: (process) =>
      Effect.gen(function* () {
        const calls = [
          process.callTool("get_readings", { page: 1 }),
          process.callTool("broken", {}),
        ];
        for (const call of calls) yield* process.print(`${(yield* Effect.flip(call)).message}\n`);
        return 0;
      }).pipe(Effect.orDie),
    hang: () => Effect.never,
    many: (process) =>
      Effect.gen(function* () {
        const pages = Array.from({ length: 40 }, (_, index) => index + 1);
        // All in flight at once.
        const results = yield* Effect.forEach(
          pages,
          (page) => process.callTool("get_readings", { sensor: "t1", page }),
          { concurrency: "unbounded" },
        );
        yield* process.print(`${results.length} calls\n`);
        return 0;
      }).pipe(Effect.orDie),
    approval: (process) =>
      Effect.gen(function* () {
        const answer = yield* process.callTool("approve", {});
        yield* process.print(`${String(answer)}\n`);
        return 0;
      }).pipe(Effect.orDie),
  }) satisfies Record<string, MemorySandbox.Interpreter>;

/** Runs a command: a shell line by its text, `program <name>` from `programs`. */
const interpreter =
  (gate: Deferred.Deferred<void>): MemorySandbox.Interpreter =>
  (process) => {
    if (process.command.startsWith("echo ")) {
      return Effect.as(process.print(`${process.command.slice(5)}\n`), 0);
    }
    if (process.command.startsWith("read ")) {
      const file = Option.getOrElse(process.readFile(process.command.slice(5)), () => "none");
      return Effect.as(process.print(file), 0);
    }
    if (process.command === "exit 3") return Effect.succeed(3);
    if (process.command === "long") {
      const lines = Array.from({ length: 5_000 }, (_, index) => `line ${index}\n`);
      return Effect.as(process.print(lines.join("")), 7);
    }
    const name = process.command.replace(/^program /u, "");
    const program = new Map<string, MemorySandbox.Interpreter>(Object.entries(programs(gate))).get(
      name,
    );
    return program === undefined
      ? Effect.as(process.print(`no program ${name}\n`), 127)
      : program(process);
  };

interface FixtureOptions {
  readonly checkAfterMs?: number;
  readonly maxOutputBytes?: number;
  /** Changes what the sandboxes do, to stall or count an operation. */
  readonly around?: (handle: Sandbox.Sandbox) => Partial<Sandbox.Sandbox>;
}

const fixture = (options: FixtureOptions = {}) =>
  Effect.gen(function* () {
    runs = {};
    answered = 0;
    const gate = yield* Deferred.make<void>();
    const sandboxes = yield* MemorySandbox.make(interpreter(gate));
    const sandbox = SandboxTools.extension({
      tools: [GetReadings, SaveNote, Approve, Broken],
      checkAfter: options.checkAfterMs ?? 60_000,
      maxOutputBytes: options.maxOutputBytes,
    });
    const hidden = Extension.make("hidden", { tools: [Hidden] });
    const model = scriptedModel({
      bash: { tool: "bash", args: { command: "echo hello" } },
      fail: { tool: "bash", args: { command: "exit 3" } },
      long: { tool: "bash", args: { command: "long" } },
      sum: { tool: "bash", args: { command: "program sum" } },
      gated: { tool: "bash", args: { command: "program gated" } },
      forbidden: { tool: "bash", args: { command: "program forbidden" } },
      mistakes: { tool: "bash", args: { command: "program mistakes" } },
      many: { tool: "bash", args: { command: "program many" } },
      approval: { tool: "bash", args: { command: "program approval" } },
      hang: { tool: "bash", args: { command: "program hang" } },
      read: { tool: "bash", args: { command: "read /note" } },
    });
    const store = yield* storage;
    const inner = Context.get(yield* Layer.build(sandboxes.layer), SandboxProvider);
    const provider = Layer.succeed(SandboxProvider, {
      ...inner,
      connect: (ref) =>
        Effect.map(inner.connect(ref), (handle) => ({ ...handle, ...options.around?.(handle) })),
    });
    const openHarness = Effect.gen(function* () {
      const opened = yield* open(store, model, [sandbox, hidden], provider);
      sandboxes.connect(opened.serve);
      return opened;
    });
    return { gate, sandboxes, provider: inner, openHarness };
  });

/** The `core.tool` task of the conversation's one model-issued call. */
const toolTask = (opened: Effect.Success<ReturnType<typeof open>>) =>
  Effect.map(opened.harness.inspect, (inspection) => {
    // The model-issued call is the first tool task; its nested calls come after it.
    const task = inspection.tasks.find((one) => one.record.kind === "core.tool");
    return task?.record.id;
  });

/** Whether a tool call sleeps: a run that waits for its process. */
const parked = (opened: Effect.Success<ReturnType<typeof open>>) =>
  Effect.map(opened.harness.inspect, (inspection) =>
    inspection.tasks.some(
      (task) => task.record.kind === "core.tool" && task.state.kind === "sleeping",
    ),
  );

/** A `spawn` whose caller never hears back, as one cut off by a crash or an abort. */
const stalled = (spawned: Deferred.Deferred<string>) => (handle: Sandbox.Sandbox) => ({
  spawn: (options: Parameters<Sandbox.Sandbox["spawn"]>[0]) =>
    Effect.gen(function* () {
      yield* handle.spawn(options);
      // The first caller waits for ever; one that comes later gets its answer.
      if (yield* Deferred.succeed(spawned, options.id)) return yield* Effect.never;
    }),
});

describe("Sandbox", () => {
  it.live("runs a shell command in the Session's sandbox, made once for every conversation", () =>
    Effect.gen(function* () {
      const { sandboxes, openHarness } = yield* fixture();
      const opened = yield* openHarness;
      for (const input of ["bash", "fail"]) {
        const submission = yield* opened.root.submit({ type: "input", content: input });
        yield* submission.await.pipe(Effect.timeout("5 seconds"));
      }
      const [entry] = yield* Stream.runCollect(opened.root.entries());
      const fork = yield* opened.root.fork(entry!.id, { ownership: { kind: "ownerless" } });
      const submission = yield* fork.submit({ type: "input", content: "bash" });
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [ok, failed] = yield* toolResults(opened.root);
      assert.strictEqual(textOf(ok), "hello\n\n[exit code 0]");
      assert.isFalse(ok!.isError);
      assert.include(textOf(failed), "[exit code 3]");
      assert.isTrue(failed!.isError);
      assert.strictEqual(sandboxes.made(), 1);
      yield* opened.close;
    }),
  );

  it.live("gives a program's tool calls to the harness as nested calls, each run once", () =>
    Effect.gen(function* () {
      const { openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "sum" });
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.strictEqual(textOf(result), "total=129\n\n[exit code 0]");
      assert.deepStrictEqual(runs, { get_readings: 3, save_note: 1 });
      // SAFETY: a run's details are `RunDetails`, an object.
      assert.deepInclude(result!.details as object, { status: "exited", exitCode: 0 });
      yield* opened.close;
    }),
  );

  it.live("refuses a tool that is not one of the program's", () =>
    Effect.gen(function* () {
      const { openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "forbidden" });
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.include(textOf(result), "refused: No tool hidden for this process");
      assert.isUndefined(runs["hidden"]);
      yield* opened.close;
    }),
  );

  it.live("tells a program which argument is wrong, and a failed tool's own text", () =>
    Effect.gen(function* () {
      const { openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "mistakes" });
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.include(textOf(result), "- sensor: Missing key");
      assert.include(textOf(result), "No such sensor");
      yield* opened.close;
    }),
  );

  it.live(
    "keeps a program running across a Harness restart; its later calls reach the new Harness",
    () =>
      Effect.gen(function* () {
        const { gate, sandboxes, openHarness } = yield* fixture();
        const first = yield* openHarness;
        yield* first.root.submit({ type: "input", content: "gated" });
        yield* waitFor(Effect.sync(() => answered === 1));
        // Then the host goes away while the program keeps running.
        yield* waitFor(parked(first));
        sandboxes.connect(undefined);
        yield* first.close;

        yield* Deferred.succeed(gate, undefined);
        const second = yield* openHarness;
        yield* second.harness.awaitIdle.pipe(Effect.timeout("5 seconds"));
        const [result] = yield* toolResults(second.root);
        assert.match(textOf(result), /^note=\d+:note\n\n\[exit code 0\]$/u);
        assert.deepStrictEqual(runs, { get_readings: 1, save_note: 1 });
        yield* second.close;
      }),
  );

  it.live(
    "answers a retried request with the same nested call, and refuses a bad token and an ended call",
    () =>
      Effect.gen(function* () {
        const { gate, openHarness } = yield* fixture();
        const opened = yield* openHarness;
        yield* opened.root.submit({ type: "input", content: "gated" });
        yield* waitFor(Effect.sync(() => answered === 1));
        // SAFETY: the call is running, so its task exists.
        const taskId = (yield* toolTask(opened)) as TaskId;
        const secret = yield* Effect.provide(Effect.service(Bridge.BridgeSecret), SecretLive);
        const token = yield* secret.sign(taskId);
        const message = {
          _tag: "Call",
          tool: "get_readings",
          args: { sensor: "t1", page: 3 },
        } as const;
        const request = { taskId, key: "c1", authorization: `Bearer ${token}`, message };

        const retried = yield* opened.serve(request);
        assert.deepStrictEqual(retried, { ok: { values: [31, 32], next: null } });
        assert.strictEqual(runs["get_readings"], 1);

        const forged = yield* Effect.flip(
          opened.serve({ ...request, authorization: "Bearer forged" }),
        );
        assert.strictEqual(forged._tag, "BridgeUnauthorized");

        yield* Deferred.succeed(gate, undefined);
        yield* opened.harness.awaitIdle.pipe(Effect.timeout("5 seconds"));
        const late = yield* Effect.flip(opened.serve({ ...request, key: "c9" }));
        assert.strictEqual(late._tag, "BridgeCallEnded");
        yield* opened.close;
      }),
  );

  it.live("ends a call whose process the sandbox lost, when the watchdog checks", () =>
    Effect.gen(function* () {
      const spawned = yield* Deferred.make<null>();
      const { sandboxes, openHarness } = yield* fixture({
        checkAfterMs: 200,
        around: (handle) => ({
          spawn: (options) => Effect.tap(handle.spawn(options), Deferred.succeed(spawned, null)),
        }),
      });
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "hang" });
      yield* Deferred.await(spawned);
      yield* sandboxes.reset;
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.include(textOf(result), "The sandbox lost this process");
      // SAFETY: as above.
      assert.deepInclude(result!.details as object, { status: "lost" });
      yield* opened.close;
    }),
  );

  it.live("checks on a running process each time its watchdog fires, and keeps waiting", () =>
    Effect.gen(function* () {
      let checks = 0;
      const { gate, openHarness } = yield* fixture({
        checkAfterMs: 10,
        around: (handle) => ({
          status: (id) => Effect.suspend(() => (checks++, handle.status(id))),
        }),
      });
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "gated" });
      yield* waitFor(Effect.sync(() => checks >= 3));
      yield* Deferred.succeed(gate, undefined);
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.include(textOf(result), "[exit code 0]");
      assert.deepStrictEqual(runs, { get_readings: 1, save_note: 1 });
      yield* opened.close;
    }),
  );

  it.live("an abort ends the process, while it starts and once the call waits for it", () =>
    Effect.gen(function* () {
      for (const starting of [true, false]) {
        const spawned = yield* Deferred.make<string>();
        const ids: Array<string> = [];
        const { provider, openHarness } = yield* fixture({
          around: starting
            ? stalled(spawned)
            : (handle) => ({
                spawn: (options) =>
                  Effect.tap(handle.spawn(options), () => Deferred.succeed(spawned, options.id)),
              }),
        });
        const opened = yield* openHarness;
        yield* opened.root.submit({ type: "input", content: "hang" });
        ids.push(yield* Deferred.await(spawned));
        if (!starting) yield* waitFor(parked(opened));
        yield* opened.root.abort().pipe(Effect.timeout("5 seconds"));
        const sandbox = yield* Effect.flatMap(provider.ensure("session"), provider.connect);
        assert.deepStrictEqual(yield* sandbox.status(ids[0]!), { _tag: "Exited", exitCode: -1 });
        yield* opened.close;
      }
    }),
  );

  it.live("a crash right after the process started does not start it again", () =>
    Effect.gen(function* () {
      const spawned = yield* Deferred.make<string>();
      const { gate, sandboxes, openHarness } = yield* fixture({ around: stalled(spawned) });
      const first = yield* openHarness;
      yield* first.root.submit({ type: "input", content: "gated" });
      const id = yield* Deferred.await(spawned);
      sandboxes.connect(undefined);
      yield* first.close;

      const second = yield* openHarness;
      yield* Deferred.succeed(gate, undefined);
      yield* second.harness.awaitIdle.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(second.root);
      assert.include(textOf(result), "[exit code 0]");
      assert.strictEqual(sandboxes.spawns(id), 1);
      assert.deepStrictEqual(runs, { get_readings: 1, save_note: 1 });
      yield* second.close;
    }),
  );

  it.live(
    "an answer the platform fails to give is asked for again, and the process kept",
    () =>
      Effect.gen(function* () {
        const failed = new Set<string>();
        /** Fails the first use of each operation, once it did its work: the answer is what was lost. */
        const once = <A>(name: string, effect: Effect.Effect<A, Sandbox.SandboxError>) =>
          Effect.tap(effect, () =>
            failed.has(name)
              ? Effect.void
              : Effect.andThen(
                  Effect.sync(() => failed.add(name)),
                  Effect.fail(
                    new Sandbox.SandboxError({
                      reason: new Sandbox.Unavailable({ message: "hiccup" }),
                    }),
                  ),
                ),
          );
        const { sandboxes, openHarness } = yield* fixture({
          around: (handle) => ({
            spawn: (options) => once("spawn", handle.spawn(options)),
            output: (id, maxBytes) => once("output", handle.output(id, maxBytes)),
          }),
        });
        const opened = yield* openHarness;
        const submission = yield* opened.root.submit({ type: "input", content: "sum" });
        yield* submission.await.pipe(Effect.timeout("10 seconds"));
        const [result] = yield* toolResults(opened.root);
        assert.strictEqual(textOf(result), "total=129\n\n[exit code 0]");
        assert.deepStrictEqual([...failed], ["spawn", "output"]);
        assert.deepStrictEqual(runs, { get_readings: 3, save_note: 1 });
        assert.strictEqual(sandboxes.made(), 1);
        yield* opened.close;
      }),
    15_000,
  );

  it.live("makes another sandbox when the provider no longer has the stored one", () =>
    Effect.gen(function* () {
      const { sandboxes, provider, openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const run = Effect.gen(function* () {
        const submission = yield* opened.root.submit({ type: "input", content: "bash" });
        yield* submission.await.pipe(Effect.timeout("5 seconds"));
      });
      yield* run;
      const gone = yield* provider.ensure("session");
      yield* provider.destroy(gone);
      assert.strictEqual(sandboxes.made(), 0);
      yield* run;
      const kept = yield* Sandbox.forSession.pipe(
        Effect.provideService(SandboxProvider, provider),
        Effect.provideContext(opened.context),
      );
      assert.notStrictEqual(kept.ref.id, gone.id);
      assert.strictEqual(sandboxes.made(), 1);
      const [, result] = yield* toolResults(opened.root);
      assert.strictEqual(textOf(result), "hello\n\n[exit code 0]");
      yield* opened.close;
    }),
  );

  it.live("stores the replacement, so destroying the Session's sandbox destroys that one", () =>
    Effect.gen(function* () {
      const { sandboxes, provider, openHarness } = yield* fixture();
      const opened = yield* openHarness;
      for (const last of [false, true]) {
        const submission = yield* opened.root.submit({ type: "input", content: "bash" });
        yield* submission.await.pipe(Effect.timeout("5 seconds"));
        if (!last) yield* provider.destroy(yield* provider.ensure("session"));
      }
      yield* Sandbox.destroy.pipe(
        Effect.provideService(SandboxProvider, provider),
        Effect.provideContext(opened.context),
      );
      assert.strictEqual(sandboxes.made(), 0);
      yield* opened.close;
    }),
  );

  it.live("the Session's host reaches the sandbox the commands run in", () =>
    Effect.gen(function* () {
      const { sandboxes, openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const sandbox = yield* Sandbox.forSession.pipe(
        Effect.provide(sandboxes.layer),
        Effect.provideContext(opened.context),
      );
      yield* sandbox.writeFile("/note", "from the host");
      const submission = yield* opened.root.submit({ type: "input", content: "read" });
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.strictEqual(textOf(result), "from the host\n[exit code 0]");
      yield* opened.close;
    }),
  );

  it.live("admits many tool calls in flight, each run once", () =>
    Effect.gen(function* () {
      const { openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "many" });
      yield* submission.await.pipe(Effect.timeout("10 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.strictEqual(textOf(result), "40 calls\n\n[exit code 0]");
      assert.strictEqual(runs["get_readings"], 40);
      yield* opened.close;
    }),
  );

  it.live(
    "a program waiting on a tool that parks holds no invocation: the run and the tool both sleep",
    () =>
      Effect.gen(function* () {
        const { openHarness } = yield* fixture();
        const opened = yield* openHarness;
        const submission = yield* opened.root.submit({ type: "input", content: "approval" });
        const sleepingTools = Effect.map(opened.harness.inspect, (inspection) =>
          inspection.tasks.filter(
            (task) => task.record.kind === "core.tool" && task.state.kind === "sleeping",
          ),
        );
        // The run parks on its exit, and `approve` parks on its signal, admitted from the program.
        yield* waitFor(Effect.map(sleepingTools, (tasks) => tasks.length === 2));
        const inspection = yield* opened.harness.inspect;
        assert.isFalse(
          inspection.tasks.some((task) => task.state.kind === "running"),
          "no task runs while the program waits",
        );
        const [, approve] = yield* sleepingTools;
        const delivered = yield* opened.harness.signal(approve!.record.id, Approval, "ok", null);
        assert.strictEqual(delivered, "delivered");
        yield* submission.await.pipe(Effect.timeout("5 seconds"));
        const [result] = yield* toolResults(opened.root);
        assert.strictEqual(textOf(result), "approved\n\n[exit code 0]");
        assert.strictEqual(runs["approve"], 1);
        yield* opened.close;
      }),
  );

  it.live("destroy deletes the sandbox, and can be repeated", () =>
    Effect.gen(function* () {
      const { sandboxes, openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "sum" });
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      assert.strictEqual(sandboxes.made(), 1);
      const destroy = Sandbox.destroy.pipe(
        Effect.provide(sandboxes.layer),
        Effect.provideContext(opened.context),
      );
      yield* destroy;
      assert.strictEqual(sandboxes.made(), 0);
      yield* destroy;
      yield* opened.close;
    }),
  );

  it.live(
    "a long output keeps its end and the exit code, and tells the model all it left out",
    () =>
      Effect.gen(function* () {
        const { openHarness } = yield* fixture({ maxOutputBytes: 1_000 });
        const opened = yield* openHarness;
        const submission = yield* opened.root.submit({ type: "input", content: "long" });
        yield* submission.await.pipe(Effect.timeout("5 seconds"));
        const [result] = yield* toolResults(opened.root);
        const text = textOf(result);
        assert.match(text, /line 4999\n\n\[exit code 7\]/u);
        const [, lines, bytes] = /truncated to its end: (\d+) lines, (\d+) bytes dropped/u.exec(
          text,
        )!;
        const kept = text.slice(text.indexOf("line "), text.indexOf("[exit code 7]"));
        assert.strictEqual(Number(lines) + kept.trim().split("\n").length, 5_000);
        assert.isAbove(Number(bytes), 47_000);
        yield* opened.close;
      }),
  );
});
