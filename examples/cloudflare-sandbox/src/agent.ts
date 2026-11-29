/**
 * The example's agent: `bash` and `run_in_sandbox` over the Session's container, two tools programs call, and a fake
 * model that turns `bash:<command>` and `python:<code>` messages into those calls.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Doc from "@effect-durable-harness/core/Doc";
import * as Extension from "@effect-durable-harness/core/Extension";
import * as Harness from "@effect-durable-harness/core/Harness";
import type { Message } from "@effect-durable-harness/core/Message";
import * as FauxModel from "@effect-durable-harness/core/testing/FauxModel";
import * as ProgramTools from "@effect-durable-harness/sandbox/ProgramTools";
import * as Tools from "@effect-durable-harness/sandbox/Tools";
import type { ModelRef, Models } from "@effect-durable-harness/core/Models";
import * as OpencodeModels from "@effect-durable-harness/opencode/OpencodeModels";
import { Google } from "@opencode/ai/providers";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

export const FAUX = { provider: "faux", modelId: "faux-1" } as const;
/** Gemini 4 Hydrogen: 1M tokens in, 64K out, with thinking. */
export const GEMINI = { provider: "google", modelId: "gemini-4-hydrogen" } as const;

/** The model the agent runs: the fake unless `SANDBOX_MODEL=gemini` and a key are set. */
export class ExampleModel extends Context.Service<ExampleModel, { readonly ref: ModelRef }>()(
  "@effect-durable-harness/example-cloudflare-sandbox/agent/ExampleModel",
) {}

/** What `save_note` saved, one entry per run of its handler: a second run of one call would show twice. */
export const Notes = Doc.make("example.notes", {
  version: 1,
  scope: "session",
  schema: Schema.Struct({
    notes: Schema.Array(Schema.Struct({ key: Schema.String, text: Schema.String })),
  }),
  initial: () => ({ notes: [] }),
  checkpointWhen: () => false,
});

const GetReadings = AgentTool.make("get_readings", {
  description: "One page of a sensor's readings; `next` is the next page, or null after the last.",
  parameters: Schema.Struct({ sensor: Schema.String, page: Schema.Number }),
  structuredOutput: Schema.Struct({
    values: Schema.Array(Schema.Number),
    next: Schema.NullOr(Schema.Number),
  }),
  callers: ["tools"],
  replay: "safe",
  execute: ({ page }) =>
    Effect.succeed({
      output: [{ type: "text" as const, text: `page ${page}` }],
      structuredOutput: {
        values: [page * 10 + 1, page * 10 + 2],
        next: page < 3 ? page + 1 : null,
      },
    }),
});

const SaveNote = AgentTool.make("save_note", {
  description: "Saves a note; not idempotent.",
  parameters: Schema.Struct({ text: Schema.String }),
  structuredOutput: Schema.Struct({ key: Schema.String }),
  callers: ["tools"],
  execute: ({ text }, call) =>
    Effect.gen(function* () {
      const key = call.key("note");
      yield* call.commit(
        Effect.gen(function* () {
          const doc = yield* Notes.get();
          doc.notes.push({ key, text });
        }),
      );
      return { output: [{ type: "text" as const, text: "saved" }], structuredOutput: { key } };
    }),
});

/** The live scenario's sensors. */
export const SENSORS = ["boiler", "attic", "garage", "server-room", "greenhouse"] as const;
export const PAGES = 4;
const PAGE_SIZE = 50;

/** A sensor's reading `index` on `page`, in °C with one decimal: deterministic, so a test knows the answer. */
export const reading = (sensor: string, page: number, index: number): number => {
  const s = SENSORS.findIndex((name) => name === sensor);
  // The server room runs hot on its third page only: an average over one page would miss it.
  const bias = s === 3 && page === 3 ? 400 : s * 15;
  return (((s * 7919 + page * 104_729 + index * 31) % 300) + 100 + bias) / 10;
};

/** What a test expects: each sensor's average and maximum over every page, and the hottest by average. */
export const expected = () => {
  const stats = SENSORS.map((sensor) => {
    const values = Array.from({ length: PAGES }, (_, page) =>
      Array.from({ length: PAGE_SIZE }, (_, index) => reading(sensor, page + 1, index)),
    ).flat();
    return {
      sensor,
      avg: values.reduce((a, b) => a + b, 0) / values.length,
      max: Math.max(...values),
    };
  });
  const hottest = stats.reduce((a, b) => (b.avg > a.avg ? b : a));
  return { stats, hottest: hottest.sensor };
};

const ListSensors = AgentTool.make("list_sensors", {
  description: "The names of the building's temperature sensors.",
  parameters: Schema.Struct({}),
  structuredOutput: Schema.Array(Schema.String),
  callers: ["tools"],
  replay: "safe",
  execute: () =>
    Effect.succeed({
      output: [{ type: "text" as const, text: SENSORS.join(", ") }],
      structuredOutput: [...SENSORS],
    }),
});

const GetSensorReadings = AgentTool.make("get_sensor_readings", {
  description:
    "One page of a sensor's temperature readings in °C. Pages start at 1; `next_page` is the next page, or null after the last.",
  parameters: Schema.Struct({ sensor: Schema.String, page: Schema.Int }),
  structuredOutput: Schema.Struct({
    sensor: Schema.String,
    page: Schema.Int,
    readings: Schema.Array(Schema.Number),
    next_page: Schema.NullOr(Schema.Int),
  }),
  callers: ["tools"],
  replay: "safe",
  execute: ({ sensor, page }) =>
    !SENSORS.some((name) => name === sensor) || page < 1 || page > PAGES
      ? Effect.succeed({
          output: [{ type: "text" as const, text: `No page ${page} of sensor ${sensor}` }],
          isError: true,
        })
      : Effect.succeed({
          output: [{ type: "text" as const, text: `${PAGE_SIZE} readings` }],
          structuredOutput: {
            sensor,
            page,
            readings: Array.from({ length: PAGE_SIZE }, (_, index) => reading(sensor, page, index)),
            next_page: page < PAGES ? page + 1 : null,
          },
        }),
});

const SaveReport = AgentTool.make("save_report", {
  description:
    "Saves a report for the facilities team. Not idempotent: each call files another report.",
  parameters: Schema.Struct({ title: Schema.String, body: Schema.String }),
  structuredOutput: Schema.Struct({ id: Schema.String }),
  callers: ["tools"],
  execute: ({ title, body }, call) =>
    Effect.gen(function* () {
      const key = call.key("report");
      yield* call.commit(
        Effect.gen(function* () {
          const doc = yield* Notes.get();
          doc.notes.push({ key, text: `${title}\n${body}` });
        }),
      );
      return { output: [{ type: "text" as const, text: "filed" }], structuredOutput: { id: key } };
    }),
});

const programTools = ProgramTools.tools([
  GetReadings,
  SaveNote,
  ListSensors,
  GetSensorReadings,
  SaveReport,
]);

/** The tools programs call, and the watchdog task every run needs. Always selected. */
export const Sandbox = Tools.extension({
  tools: [GetReadings, SaveNote, ListSensors, GetSensorReadings, SaveReport],
});

/** How the model reaches the sandbox: one variant per conversation, chosen with `SANDBOX_TOOLS`. */
const CodeMode = Extension.make("code-mode", {
  tools: [
    Tools.bash({ checkAfterMs: 20_000 }),
    Tools.codeMode({ tools: programTools, checkAfterMs: 20_000 }),
  ],
});
const BashDescription = Extension.make("bash-description", {
  tools: [Tools.bash({ tools: programTools, catalog: "description", checkAfterMs: 20_000 })],
});
const BashDiscover = Extension.make("bash-discover", {
  tools: [Tools.bash({ tools: programTools, catalog: "discover", checkAfterMs: 20_000 })],
});

const typed = (name: string, options: Partial<Tools.BashOptions>) =>
  Extension.make(name, {
    tools: [Tools.bash({ tools: programTools, sdk: "typed", checkAfterMs: 20_000, ...options })],
  });
const BashTypedDescription = typed("bash-typed-description", { catalog: "description" });
const BashTypedDiscover = typed("bash-typed-discover", { catalog: "discover" });
const BashTypedGuided = typed("bash-typed-guided", { catalog: "description", guidance: true });

export const Variants = {
  "code-mode": CodeMode,
  "bash-description": BashDescription,
  "bash-discover": BashDiscover,
  "bash-typed-description": BashTypedDescription,
  "bash-typed-discover": BashTypedDiscover,
  "bash-typed-guided": BashTypedGuided,
} as const;
export type Variant = keyof typeof Variants;

export const ExampleHarness = Harness.make("sandbox-example", {
  extensions: [
    Sandbox,
    CodeMode,
    BashDescription,
    BashDiscover,
    BashTypedDescription,
    BashTypedDiscover,
    BashTypedGuided,
  ],
});

/** The variant `SANDBOX_TOOLS` names; read in the object's isolate phase, so Alchemy binds it. */
export const variantConfig = Config.Literals(
  [
    "code-mode",
    "bash-description",
    "bash-discover",
    "bash-typed-description",
    "bash-typed-discover",
    "bash-typed-guided",
  ] as const,
  "SANDBOX_TOOLS",
).pipe(Config.withDefault<Variant>("code-mode"));

/** The agent of a new conversation: the model, the program tools, and the variant's sandbox tools. */
export const defaultAgent = (variant: Variant) =>
  Effect.map(Effect.service(ExampleModel), (model) => ({
    model: model.ref,
    extensions: [Sandbox, Variants[variant]],
  }));

const textOf = (message: Message | undefined): string => {
  if (message === undefined || message.role === "system") return "";
  if (Predicate.isString(message.content)) return message.content;
  return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n");
};

/** `Models` and `ExampleModel`: Gemini with `SANDBOX_MODEL=gemini` and a key, the fake otherwise. */
export const ModelsLive: Layer.Layer<Models | ExampleModel> = Layer.unwrap(
  Effect.gen(function* () {
    const model = yield* Config.option(Config.String("SANDBOX_MODEL"));
    const apiKey = yield* Config.option(Config.Redacted("GOOGLE_GENERATIVE_AI_API_KEY"));
    if (Option.getOrUndefined(model) !== "gemini" || Option.isNone(apiKey)) {
      return Layer.mergeAll(fakeModel, Layer.succeed(ExampleModel, { ref: FAUX }));
    }
    return Layer.mergeAll(
      OpencodeModels.layer([gemini(Redacted.value(apiKey.value))]).pipe(
        Layer.provide(FetchHttpClient.layer),
      ),
      Layer.succeed(ExampleModel, { ref: GEMINI }),
    );
  }).pipe(Effect.orDie),
);

const gemini = (apiKey: string): OpencodeModels.OpencodeModel => ({
  provider: GEMINI.provider,
  id: GEMINI.modelId,
  api: "opencode-ai:gemini",
  model: Google.configure({ apiKey }).model(GEMINI.modelId),
  contextWindow: 1_048_576,
  maxTokens: 65_536,
  reasoning: true,
  input: ["text", "image"],
  thinkingLevelMap: { off: null, minimal: null, xhigh: null, max: null },
  cost: { input: 0.3, output: 2.5, cacheRead: 0.03, cacheWrite: 0 },
});

/** `bash:<command>` and `python:<code>` become tool calls; a tool result is echoed back as text. */
const fakeModel = Layer.unwrap(
  Effect.sync(() => {
    const faux = FauxModel.make();
    const respond: FauxModel.FauxResponseFactory = (request) =>
      Effect.sync(() => {
        faux.appendResponses([respond]);
        const last = request.messages.findLast((message) => message.role !== "system");
        if (last?.role === "toolResult") return FauxModel.text(`result: ${textOf(last)}`);
        const text = textOf(last);
        if (text.startsWith("bash:")) return FauxModel.toolCall("bash", { command: text.slice(5) });
        if (text.startsWith("python:")) {
          return FauxModel.toolCall("run_in_sandbox", { language: "python", code: text.slice(7) });
        }
        return FauxModel.text("say bash:<command> or python:<code>");
      });
    faux.setResponses([respond]);
    return faux.layer;
  }),
);
