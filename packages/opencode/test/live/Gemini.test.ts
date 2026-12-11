/**
 * Two live turns through `OpencodeModels.layer` and the real `fetch`, against `gemini-3.8-flash`, the default model,
 * and against `gemini-4-hydrogen`, which refuses a thinking budget: the model calls a tool, and the next request replays
 * the call with the thought signature it came with.
 * Opt-in: it runs only under `test:live`, and is skipped without `GOOGLE_GENERATIVE_AI_API_KEY`.
 */
import { assert, describe, it } from "@effect/vitest";
import { google } from "@opencode/ai/providers";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import type {
  Message,
  ThinkingLevel,
  ToolResultMessage,
} from "@effect-durable-harness/core/Message";
import * as OpencodeModels from "@effect-durable-harness/opencode/OpencodeModels";
import { recordingFetch } from "../support/Http.ts";
import { collect, fetchLayer, gemini38, withGeminiId } from "../support/Models.ts";

const apiKey = process.env["GOOGLE_GENERATIVE_AI_API_KEY"];

const messages: ReadonlyArray<Message> = [
  {
    role: "system",
    content:
      "You are a careful assistant. Before answering anything about weather, call get_weather.",
    toolsAdded: [
      {
        name: "get_weather",
        description: "Current weather for a city: temperature in Celsius and sky.",
        parameters: {
          type: "object",
          properties: { city: { type: "string", description: "City name" } },
          required: ["city"],
          additionalProperties: false,
        },
      },
    ],
    timestamp: 1,
  },
  { role: "user", content: "What is the weather in Bogotá right now?", timestamp: 2 },
];

const SentParts = Schema.Struct({
  generationConfig: Schema.optional(
    Schema.Struct({
      thinkingConfig: Schema.optional(
        Schema.Struct({
          thinkingLevel: Schema.optional(Schema.String),
          thinkingBudget: Schema.optional(Schema.Number),
        }),
      ),
    }),
  ),
  contents: Schema.Array(
    Schema.Struct({
      role: Schema.String,
      parts: Schema.Array(
        Schema.Struct({
          functionCall: Schema.optional(Schema.Struct({ name: Schema.String })),
          thoughtSignature: Schema.optional(Schema.String),
        }),
      ),
    }),
  ),
});

/** `gemini-4-hydrogen`: thinking cannot be turned off, no `minimal`, and an `xhigh` level. */
const hydrogen = withGeminiId("gemini-4-hydrogen", {
  thinkingLevelMap: { off: null, minimal: null, xhigh: "xhigh", max: null },
});

const cases: ReadonlyArray<{
  readonly model: OpencodeModels.OpencodeModel;
  readonly reasoning: ThinkingLevel | undefined;
  readonly sentLevel: string | undefined;
}> = [
  { model: gemini38, reasoning: undefined, sentLevel: "low" },
  { model: hydrogen, reasoning: "low", sentLevel: "low" },
  { model: hydrogen, reasoning: undefined, sentLevel: "low" },
];

describe.skipIf(apiKey === undefined).each(cases)(
  "live turns ($model.id, thinking $reasoning)",
  ({ model: metadata, reasoning, sentLevel }) => {
    it.live(
      "a tool call, then its result: the call goes back with its thought signature",
      () =>
        Effect.gen(function* () {
          const model: OpencodeModels.OpencodeModel = {
            ...metadata,
            model: google({ apiKey: apiKey ?? "" }).model(metadata.id),
          };
          const recorder = recordingFetch(globalThis.fetch);
          const layer = OpencodeModels.layer([model]).pipe(
            Layer.provide(fetchLayer(recorder.fetch)),
          );

          const first = yield* collect(model, { messages, options: {}, reasoning }).pipe(
            Effect.provide(layer),
          );
          assert.isUndefined(first.terminal.errorMessage, first.terminal.errorMessage);
          assert.strictEqual(first.terminal.stopReason, "toolUse");
          const call = first.terminal.content.find((block) => block.type === "toolCall");
          assert.strictEqual(call?.type === "toolCall" ? call.name : undefined, "get_weather");
          const signature = call?.type === "toolCall" ? call.thoughtSignature : undefined;
          assert.isString(signature, "Gemini 3 signs its first function call");
          assert.isAbove(first.terminal.usage.input, 0);
          assert.isAbove(first.terminal.usage.cost.total, 0);

          const result: ToolResultMessage = {
            role: "toolResult",
            toolCallId: call?.id ?? "",
            toolName: "get_weather",
            content: [{ type: "text", text: "22°C, sunny" }],
            isError: false,
            timestamp: 4,
          };
          const second = yield* collect(model, {
            messages: [...messages, first.terminal, result],
            options: {},
            reasoning,
          }).pipe(Effect.provide(layer));
          assert.isUndefined(second.terminal.errorMessage, second.terminal.errorMessage);
          assert.strictEqual(second.terminal.stopReason, "stop");
          assert.isTrue(second.terminal.content.some((block) => block.type === "text"));

          const sent = yield* Schema.decodeUnknownEffect(SentParts)(recorder.requests[1]?.body);
          const replayed = sent.contents
            .flatMap((content) => content.parts)
            .find((part) => part.functionCall !== undefined);
          assert.strictEqual(replayed?.thoughtSignature, signature);
          const thinking = sent.generationConfig?.thinkingConfig;
          assert.strictEqual(thinking?.thinkingLevel, sentLevel);
          assert.isUndefined(thinking?.thinkingBudget);
        }),
      60_000,
    );
  },
);
