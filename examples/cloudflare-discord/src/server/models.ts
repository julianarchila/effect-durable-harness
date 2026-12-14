/**
 * The model services: Gemini through `@effect-durable-harness/opencode`, or with `DISCORD_MODEL=faux` a fake that
 * the workerd tests drive with no key.
 */
import { google } from "@opencode/ai/providers";
import type { Message } from "@effect-durable-harness/core/Message";
import type { Models } from "@effect-durable-harness/core/Models";
import * as FauxModel from "@effect-durable-harness/core/testing/FauxModel";
import * as OpencodeModels from "@effect-durable-harness/opencode/OpencodeModels";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import { DiscordModel } from "./agent/discord.ts";

export const GEMINI = { provider: "google", modelId: "gemini-3.8-flash" } as const;
export const FAUX = { provider: "faux", modelId: "faux-1" } as const;

/**
 * `Models` and `DiscordModel`, from the Worker's env: the fake with `DISCORD_MODEL=faux` or without a key, Gemini
 * otherwise. Read when the Worker's init builds the object's Layer, so Alchemy binds both; `doppler run --`
 * provides the key.
 */
export const ModelsLive: Layer.Layer<Models | DiscordModel> = Layer.unwrap(
  Effect.gen(function* () {
    const model = yield* Config.option(Config.String("DISCORD_MODEL"));
    const apiKey = yield* Config.option(Config.Redacted("GOOGLE_GENERATIVE_AI_API_KEY"));
    if (Option.getOrUndefined(model) === "faux" || Option.isNone(apiKey)) {
      return Layer.mergeAll(fakeModel, Layer.succeed(DiscordModel, { ref: FAUX }));
    }
    return Layer.mergeAll(
      OpencodeModels.layer([gemini(Redacted.value(apiKey.value))]).pipe(
        Layer.provide(FetchHttpClient.layer),
      ),
      Layer.succeed(DiscordModel, { ref: GEMINI }),
    );
  }).pipe(Effect.orDie),
);

const gemini = (apiKey: string): OpencodeModels.OpencodeModel => ({
  provider: GEMINI.provider,
  id: GEMINI.modelId,
  api: "opencode-ai:gemini",
  model: google({ apiKey }).model(GEMINI.modelId),
  contextWindow: 1_048_576,
  maxTokens: 65_536,
  reasoning: true,
  input: ["text", "image"],
  thinkingLevelMap: { off: null, minimal: null, xhigh: null, max: null },
  cost: { input: 0.3, output: 2.5, cacheRead: 0.03, cacheWrite: 0 },
});

/**
 * The fake model answers from the request alone, so it behaves the same after a restart. On the last user message
 * (its last line, with the `[author] ` prefix stripped):
 *
 * - `remind me in <n> seconds to <text>` calls `set_reminder`;
 * - `i am <customer id>` calls `set_customer`;
 * - `open a ticket about <issue>` calls `open_ticket`;
 * - `my <item>` anywhere (`my keyboard arrived broken`) calls `list_orders`;
 * - `where is order <id>` calls `lookup_order`, `refund <id> <cents>` calls `refund_order`, and `human` anywhere
 *   calls `escalate`: the shop's tools;
 * - anything else gets `answer: <text>`.
 *
 * On a tool result it answers `<tool>: <result>`; for `list_orders`, with the one order whose line names the
 * described item, when exactly one does.
 */
const fakeModel = Layer.unwrap(
  Effect.sync(() => {
    const faux = FauxModel.make({ tokensPerSecond: 200 });
    const respond: FauxModel.FauxResponseFactory = (request) =>
      Effect.sync(() => {
        faux.appendResponses([respond]);
        const last = request.messages.findLast((message) => message.role !== "system");
        if (last?.role === "toolResult") {
          // A described order is the listed one whose line names the item: "my keyboard" finds the keyboard.
          if (last.toolName === "list_orders") {
            return FauxModel.text(
              `list_orders: ${pickOrder(textOf(last), describedItem(request.messages))}`,
            );
          }
          return FauxModel.text(`${last.toolName}: ${textOf(last)}`);
        }
        const text = (textOf(last).split("\n").at(-1) ?? "").replace(/^\[[^\]]*\] /u, "").trim();
        const remind = /^remind me in (\d+) seconds? to (.+)$/u.exec(text);
        if (remind !== null) {
          return FauxModel.toolCall("set_reminder", {
            delaySeconds: Number(remind[1]),
            text: remind[2] ?? "",
          });
        }
        const customer = /^i am (c-[a-z0-9-]+)$/u.exec(text);
        if (customer !== null) {
          return FauxModel.toolCall("set_customer", { customerId: customer[1] ?? "" });
        }
        const ticket = /^open a ticket about (.+)$/u.exec(text);
        if (ticket !== null) return FauxModel.toolCall("open_ticket", { issue: ticket[1] ?? "" });
        const lookup = /^where is order (\S+?)\??$/u.exec(text);
        if (lookup !== null) {
          return FauxModel.toolCall("lookup_order", { orderId: lookup[1] ?? "" });
        }
        const refund = /^refund (\S+) (\d+)$/u.exec(text);
        if (refund !== null) {
          return FauxModel.toolCall("refund_order", {
            orderId: refund[1] ?? "",
            amountCents: Number(refund[2]),
          });
        }
        if (DESCRIBED.test(text)) return FauxModel.toolCall("list_orders", {});
        if (/\bhuman\b/u.test(text)) return FauxModel.toolCall("escalate", { reason: text });
        return FauxModel.text(`answer: ${text}`);
      });
    faux.setResponses([respond]);
    return faux.layer;
  }),
);

/** "my keyboard arrived broken": an order described by its item, not its ID. */
const DESCRIBED = /\bmy (\p{L}+)/u;

/** The item the last user message describes, if it describes one. */
const describedItem = (messages: ReadonlyArray<Message>): string | undefined => {
  const user = messages.findLast((message) => message.role === "user");
  return DESCRIBED.exec(textOf(user).split("\n").at(-1) ?? "")?.[1]?.toLowerCase();
};

/** The one listed order that names `item`; the whole list when none or several do. */
const pickOrder = (list: string, item: string | undefined): string => {
  if (item === undefined) return list;
  const matches = list.split("\n").filter((line) => line.toLowerCase().includes(item));
  return matches.length === 1 ? (matches[0] ?? list) : list;
};

const textOf = (message: Message | undefined): string => {
  if (message === undefined || message.role === "system") return "";
  if (Predicate.isString(message.content)) return message.content;
  return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n");
};
