import { assert, describe, it } from "@effect/vitest";
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import type { TaskId } from "@effect-durable-harness/core/Ids";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Bridge from "../src/Bridge.ts";
import * as Memory from "../src/Memory.ts";
import * as ProgramTools from "../src/ProgramTools.ts";
import { SandboxDoc } from "../src/Sandbox.ts";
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

/** Registered, but not one of the program's tools. */
const Hidden = AgentTool.make("hidden", {
  description: "Not for programs.",
  parameters: Schema.Struct({}),
  callers: ["tools"],
  execute: () => Effect.sync(() => (count("hidden"), AgentTool.text("secret"))),
});

const programTools = ProgramTools.tools([GetReadings, SaveNote]);

/** Programs by the code the model sends: what the sandbox runs for it. */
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
    hang: () => Effect.never,
  }) satisfies Record<string, Memory.Interpreter>;

/** Runs a command: `bash` commands by their text, programs by the code file they name. */
const interpreter =
  (gate: Deferred.Deferred<void>): Memory.Interpreter =>
  (process) => {
    if (process.command.startsWith("echo ")) {
      return Effect.as(process.print(`${process.command.slice(5)}\n`), 0);
    }
    if (process.command === "exit 3") return Effect.succeed(3);
    const path = process.command.split(" ")[1] ?? "";
    const code = Option.getOrElse(process.readFile(path), () => "");
    const program = new Map<string, Memory.Interpreter>(Object.entries(programs(gate))).get(code);
    return program === undefined
      ? Effect.as(process.print(`no program ${code}\n`), 127)
      : program(process);
  };

const fixture = (options: { readonly checkAfterMs?: number } = {}) =>
  Effect.gen(function* () {
    runs = {};
    const gate = yield* Deferred.make<void>();
    const sandboxes = yield* Memory.make(interpreter(gate));
    const tuning = { checkAfterMs: options.checkAfterMs ?? 60_000 };
    const extension = Tools.extension({
      tools: [
        Tools.bash(tuning),
        Tools.codeMode({ ...tuning, tools: programTools }),
        GetReadings,
        SaveNote,
        Hidden,
      ],
    });
    const model = scriptedModel({
      bash: { tool: "bash", args: { command: "echo hello" } },
      fail: { tool: "bash", args: { command: "exit 3" } },
      sum: { tool: "run_in_sandbox", args: { language: "python", code: "sum" } },
      gated: { tool: "run_in_sandbox", args: { language: "python", code: "gated" } },
      forbidden: { tool: "run_in_sandbox", args: { language: "python", code: "forbidden" } },
      hang: { tool: "run_in_sandbox", args: { language: "python", code: "hang" } },
    });
    const store = yield* storage;
    const openHarness = Effect.gen(function* () {
      const opened = yield* open(store, model, [extension], sandboxes.layer);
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
      assert.deepInclude(result!.details as object, { calls: 4, status: "exited" });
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
    "answers a retried request from the same reply, and refuses a bad token and an ended call",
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
});

void SandboxDoc;
