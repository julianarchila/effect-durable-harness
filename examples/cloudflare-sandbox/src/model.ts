/**
 * The example's model: Gemini 4 Hydrogen with `SANDBOX_MODEL=gemini` and a key, otherwise a fake that turns a
 * `bash:<command>` message into a `bash` call.
 */
import type { Message } from "@effect-durable-harness/core/Message";
import type { ModelRef, Models } from "@effect-durable-harness/core/Models";
import * as FauxModel from "@effect-durable-harness/core/testing/FauxModel";
import * as OpencodeModels from "@effect-durable-harness/opencode/OpencodeModels";
import { Google } from "@opencode/ai/providers";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";

const FAUX = { provider: "faux", modelId: "faux-1" } as const;
/** Gemini 4 Hydrogen: 1M tokens in, 64K out, with thinking. */
const GEMINI = { provider: "google", modelId: "gemini-4-hydrogen" } as const;

/** The model new conversations run. */
export class ExampleModel extends Context.Service<ExampleModel, { readonly ref: ModelRef }>()(
  "@effect-durable-harness/example-cloudflare-sandbox/model/ExampleModel",
) {}

/** `Models` and `ExampleModel`: Gemini with `SANDBOX_MODEL=gemini` and a key, the fake otherwise. */
export const ModelsLive: Layer.Layer<Models | ExampleModel> = Layer.unwrap(
  Effect.gen(function* () {
    const model = yield* Config.option(Config.String("SANDBOX_MODEL"));
    const apiKey = yield* Config.option(Config.Redacted("GOOGLE_GENERATIVE_AI_API_KEY"));
    if (Option.getOrUndefined(model) !== "gemini" || Option.isNone(apiKey)) {
      return Layer.mergeAll(fake, Layer.succeed(ExampleModel, { ref: FAUX }));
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

const textOf = (message: Message | undefined): string => {
  if (message === undefined || message.role === "system") return "";
  if (Predicate.isString(message.content)) return message.content;
  return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n");
};

/** `bash:<command>` becomes a `bash` call; a tool result is echoed back as text. */
const fake = Layer.unwrap(
  Effect.sync(() => {
    const faux = FauxModel.make();
    const respond: FauxModel.FauxResponseFactory = (request) =>
      Effect.sync(() => {
        faux.appendResponses([respond]);
        const last = request.messages.findLast((message) => message.role !== "system");
        if (last?.role === "toolResult") return FauxModel.text(`result: ${textOf(last)}`);
        const text = textOf(last);
        return text.startsWith("bash:")
          ? FauxModel.toolCall("bash", { command: text.slice(5) })
          : FauxModel.text("say bash:<command>");
      });
    faux.setResponses([respond]);
    return faux.layer;
  }),
);
