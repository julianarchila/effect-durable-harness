/**
 * The model services: Gemini or Claude through `@effect-durable-harness/opencode`, or with `CHAT_MODEL=faux` a scripted
 * fake that the workerd tests drive with no key.
 */
import { anthropic, google } from "@opencode/ai/providers";
import { type Message, fileLine } from "@effect-durable-harness/core/Message";
import type { Models } from "@effect-durable-harness/core/Models";
import * as FauxModel from "@effect-durable-harness/core/testing/FauxModel";
import * as OpencodeModels from "@effect-durable-harness/opencode/OpencodeModels";
import * as SandboxFiles from "@effect-durable-harness/sandbox/SandboxFiles";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import { parseAttribution, parseScheduledInput } from "../protocol.ts";
import { ChatModel } from "./agent/chat.ts";

export const FAUX = { provider: "faux", modelId: "faux-1" } as const;

/**
 * `Models` and `ChatModel`, from the Worker's env: the model `CHAT_MODEL` names (default `gemini-3.8-flash`), or the
 * fake with `CHAT_MODEL=faux` or without its key. Read when the Worker's init builds the object's Layer, so Alchemy
 * binds them; `doppler run --` provides the keys.
 */
export const ModelsLive: Layer.Layer<Models | ChatModel> = Layer.unwrap(
  Effect.gen(function* () {
    const chatModel = yield* Config.option(Config.String("CHAT_MODEL"));
    const googleKey = yield* Config.option(Config.Redacted("GOOGLE_GENERATIVE_AI_API_KEY"));
    const anthropicKey = yield* Config.option(Config.Redacted("ANTHROPIC_API_KEY"));
    const name = Option.getOrElse(chatModel, () => "gemini-3.8-flash");
    const catalog = [
      ...Option.match(googleKey, {
        onNone: () => [],
        onSome: (key) => geminis(Redacted.value(key)),
      }),
      ...Option.match(anthropicKey, {
        onNone: () => [],
        onSome: (key) => [haiku(Redacted.value(key))],
      }),
    ];
    const model = catalog.find((one) => one.id === name);
    if (model === undefined) {
      return Layer.mergeAll(fakeModel, Layer.succeed(ChatModel, { ref: FAUX }));
    }
    return Layer.mergeAll(
      OpencodeModels.layer([model]).pipe(Layer.provide(FetchHttpClient.layer)),
      Layer.succeed(ChatModel, { ref: { provider: model.provider, modelId: model.id } }),
    );
  }).pipe(Effect.orDie),
);

/** The Gemini models, with their prices per million tokens. The levels a model lacks are null. */
const geminis = (apiKey: string): ReadonlyArray<OpencodeModels.OpencodeModel> =>
  [
    {
      id: "gemini-3.8-flash",
      levels: { off: null, minimal: null, xhigh: null, max: null },
      cost: { input: 0.3, output: 2.5, cacheRead: 0.03, cacheWrite: 0 },
    },
    {
      id: "gemini-helium",
      levels: { off: null, max: null },
      cost: { input: 1.5, output: 7.5, cacheRead: 0.075, cacheWrite: 0 },
    },
    {
      id: "gemini-4-neon",
      levels: { off: null, minimal: null, max: null },
      cost: { input: 3, output: 15, cacheRead: 0.15, cacheWrite: 0 },
    },
  ].map(({ id, levels, cost }) => ({
    provider: "google",
    id,
    api: "opencode-ai:gemini",
    model: google({ apiKey }).model(id),
    contextWindow: 1_048_576,
    maxTokens: 65_536,
    reasoning: true,
    input: ["text", "image", "pdf"],
    thinkingLevelMap: levels,
    cost,
  }));

const haiku = (apiKey: string): OpencodeModels.OpencodeModel => ({
  provider: "anthropic",
  id: "claude-haiku-5-5",
  api: "opencode-ai:anthropic-messages",
  model: anthropic({ apiKey }).model("claude-haiku-5-5"),
  contextWindow: 1_000_000,
  maxTokens: 64_000,
  reasoning: true,
  input: ["text", "image", "pdf"],
  supportsMidConvoSystemMessages: true,
  thinkingLevelMap: { xhigh: "xhigh", max: "max" },
  cost: {
    input: 0.1,
    output: 0.5,
    cacheRead: 0.01,
    cacheWrite: 0.125,
    tiers: [
      { inputTokensAbove: 100_000, input: 0.5, output: 2.5, cacheRead: 0.05, cacheWrite: 0.625 },
    ],
  },
});

const textOf = (message: Message | undefined): string => {
  if (message === undefined || message.role === "system") return "";
  if (Predicate.isString(message.content)) return message.content;
  // A file is its line, as a model reads it.
  return message.content
    .flatMap((part) =>
      part.type === "text" ? [part.text] : part.type === "file" ? [fileLine(part.file)] : [],
    )
    .join("\n");
};

/**
 * The paths in the sandbox of a message's files, in their order: of a file left as a block, and of one the loader
 * wrote as its line (`[file <ID>: <name> (…)]`).
 */
const filePaths = (message: Message | undefined): ReadonlyArray<string> => {
  if (message?.role !== "user" || Predicate.isString(message.content)) return [];
  return message.content.flatMap((part) => {
    if (part.type === "file") return [SandboxFiles.pathOf(part.file)];
    if (part.type !== "text") return [];
    const line = /^\[file (\S+): (.+?) \(/u.exec(part.text);
    return line === null ? [] : [`/files/${line[1]}/${line[2]}`];
  });
};

/**
 * The fake model answers from the request alone, so it behaves the same after a restart; `FauxModel.Test`'s
 * scripted queue would not survive one, and the tests drive the object from outside it. On a user message
 * (attribution stripped):
 *
 * - `weather <place>`, `dice`, `schedule <seconds> <instruction>`, `search <question>` call the matching tool;
 * - a scheduled delivery answers `done: <instruction>`;
 * - `bash:<command>` runs it in the sandbox, `read:<file>` calls `read_file` and `send:<file>` calls `send_file`;
 *   in each, `{file1}` stands for the path in the sandbox of the message's first file, and so on;
 * - the search subagent's question calls `search_conversations`;
 * - anything else is echoed with padding that streams for about three seconds.
 *
 * On a tool result it answers `<tool>: <result>`.
 */
const fakeModel = Layer.unwrap(
  Effect.sync(() => {
    const faux = FauxModel.make({ tokensPerSecond: 40 });
    const respond: FauxModel.FauxResponseFactory = (request) =>
      Effect.sync(() => {
        faux.appendResponses([respond]);
        // The last message the conversation sent: a section that changed (the clock) adds a system message after it.
        const last = request.messages.findLast((message) => message.role !== "system");
        if (last?.role === "toolResult") {
          return FauxModel.text(`${last.toolName}: ${textOf(last)}`);
        }
        const { text } = parseAttribution(textOf(last).trim());
        const scheduled = parseScheduledInput(text);
        if (scheduled !== undefined) return FauxModel.text(`done: ${scheduled}`);
        const question = /^Answer this question using search_conversations: (.+)$/mu.exec(text);
        if (question !== null) {
          return FauxModel.toolCall("search_conversations", { term: question[1] ?? "" });
        }
        // The text of the prompt alone: the loader writes a file's line, and a text file's content, after it.
        const prompt = (text.split("\n[file ")[0] ?? "").trim();
        const command = filePaths(last).reduce(
          (line, path, index) => line.replaceAll(`{file${index + 1}}`, path),
          prompt,
        );
        if (command.startsWith("bash:")) {
          return FauxModel.toolCall("bash", { command: command.slice(5) });
        }
        if (command.startsWith("read:")) {
          return FauxModel.toolCall("read_file", { file: command.slice(5) });
        }
        if (command.startsWith("send:")) {
          return FauxModel.toolCall("send_file", { file: command.slice(5) });
        }
        const weather = /^weather (.+)$/u.exec(text);
        if (weather !== null)
          return FauxModel.toolCall("get_weather", { location: weather[1] ?? "" });
        if (text === "dice") return FauxModel.toolCall("roll_dice", {});
        const schedule = /^schedule (\d+) (.+)$/u.exec(text);
        if (schedule !== null) {
          return FauxModel.toolCall("schedule", {
            delaySeconds: Number(schedule[1]),
            instruction: schedule[2] ?? "",
          });
        }
        const search = /^search (.+)$/u.exec(text);
        if (search !== null) {
          return FauxModel.toolCall("search_history", { question: search[1] ?? "" });
        }
        return FauxModel.text(`echo: ${text}. ${"and so on ".repeat(30)}`.trim());
      });
    faux.setResponses([respond]);
    return faux.layer;
  }),
);
