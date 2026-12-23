import { assert, describe, it } from "@effect/vitest";
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import type { TaskId } from "@effect-durable-harness/core/Ids";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Signal from "@effect-durable-harness/core/Signal";
import * as Bridge from "../src/Bridge.ts";
import * as Memory from "../src/Memory.ts";
import { destroyAll } from "../src/Sandbox.ts";
import * as Tools from "../src/Tools.ts";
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
        // All in flight at once: more than the 16 keys the run used to listen on.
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
  }) satisfies Record<string, Memory.Interpreter>;

/** Runs a command: a shell line by its text, `program <name>` from `programs`. */
const interpreter =
  (gate: Deferred.Deferred<void>): Memory.Interpreter =>
  (process) => {
    if (process.command.startsWith("echo ")) {
      return Effect.as(process.print(`${process.command.slice(5)}\n`), 0);
    }
    if (process.command === "exit 3") return Effect.succeed(3);
    if (process.command === "long") {
      const lines = Array.from({ length: 5_000 }, (_, index) => `line ${index}\n`);
      return Effect.as(process.print(lines.join("")), 7);
    }
    const name = process.command.replace(/^program /u, "");
    const program = new Map<string, Memory.Interpreter>(Object.entries(programs(gate))).get(name);
    return program === undefined
      ? Effect.as(process.print(`no program ${name}\n`), 127)
      : program(process);
  };

const fixture = (options: { readonly checkAfterMs?: number } = {}) =>
  Effect.gen(function* () {
    runs = {};
    const gate = yield* Deferred.make<void>();
    const sandboxes = yield* Memory.make(interpreter(gate));
    const sandbox = Tools.extension({
      tools: [GetReadings, SaveNote, Approve, Broken],
      checkAfter: options.checkAfterMs ?? 60_000,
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
    });
    const store = yield* storage;
    const openHarness = Effect.gen(function* () {
      const opened = yield* open(store, model, [sandbox, hidden], sandboxes.layer);
      sandboxes.connect(opened.serve);
      return opened;
    });
    return { gate, sandboxes, openHarness };
  });

/** The `core.tool` task of the conversation's one model-issued call. */
const toolTask = (opened: Effect.Success<ReturnType<typeof open>>) =>
  Effect.map(opened.harness.inspect, (inspection) => {
    // The model-issued call is the first tool task; its nested calls come after it.
    const task = inspection.tasks.find((one) => one.record.kind === "core.tool");
    return task?.record.id;
  });

describe("Sandbox", () => {
  it.live(
    "runs a shell command in the conversation's sandbox, made once and kept in its document",
    () =>
      Effect.gen(function* () {
        const { sandboxes, openHarness } = yield* fixture();
        const opened = yield* openHarness;
        for (const input of ["bash", "fail"]) {
          const submission = yield* opened.root.submit({ type: "input", content: input });
          yield* submission.await.pipe(Effect.timeout("5 seconds"));
        }
        const [ok, failed] = yield* toolResults(opened.root);
        assert.strictEqual(textOf(ok), "hello\n\n[exit code 0]");
        assert.isFalse(ok!.isError);
        assert.include(textOf(failed), "[exit code 3]");
        assert.isTrue(failed!.isError);
        assert.strictEqual(sandboxes.made(), 1);
        const doc = yield* opened.harness.conversation(opened.root.id);
        assert.isTrue(Option.isSome(doc));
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
        yield* waitFor(Effect.sync(() => runs["get_readings"] === 1));
        // The call parks once it answered; then the host goes away while the program keeps running.
        yield* waitFor(
          Effect.map(first.harness.inspect, (inspection) =>
            inspection.tasks.some(
              (task) => task.record.kind === "core.tool" && task.state.kind === "sleeping",
            ),
          ),
        );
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
        yield* waitFor(Effect.sync(() => runs["get_readings"] === 1));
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
      const { sandboxes, openHarness } = yield* fixture({ checkAfterMs: 200 });
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "hang" });
      yield* waitFor(
        Effect.map(opened.harness.inspect, (inspection) =>
          inspection.tasks.some(
            (task) => task.record.kind === "core.tool" && task.state.kind === "sleeping",
          ),
        ),
      );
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
      const { gate, openHarness } = yield* fixture({ checkAfterMs: 100 });
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "gated" });
      yield* Effect.sleep("450 millis");
      yield* Deferred.succeed(gate, undefined);
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.include(textOf(result), "[exit code 0]");
      assert.deepStrictEqual(runs, { get_readings: 1, save_note: 1 });
      yield* opened.close;
    }),
  );
  it.live("admits more tool calls in flight than the run once listened for, each run once", () =>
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

  it.live("destroyAll destroys the sandboxes the conversations made, and can be repeated", () =>
    Effect.gen(function* () {
      const { sandboxes, openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "sum" });
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      assert.strictEqual(sandboxes.made(), 1);
      const destroy = destroyAll.pipe(
        Effect.provide(sandboxes.layer),
        Effect.provideContext(opened.context),
      );
      yield* destroy;
      assert.strictEqual(sandboxes.made(), 0);
      yield* destroy;
      yield* opened.close;
    }),
  );

  it.live("a long output keeps its end and the exit code", () =>
    Effect.gen(function* () {
      const { openHarness } = yield* fixture();
      const opened = yield* openHarness;
      const submission = yield* opened.root.submit({ type: "input", content: "long" });
      yield* submission.await.pipe(Effect.timeout("5 seconds"));
      const [result] = yield* toolResults(opened.root);
      assert.match(textOf(result), /line 4999\n\n\[exit code 7\]/u);
      yield* opened.close;
    }),
  );
});
