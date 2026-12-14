/**
 * The Discord agent's contract: its tools, its extension and `DiscordHarness`. Its document is in `documents.ts`;
 * its tasks are declared in files of their own under `tasks/`, next to their handler Layers, and `discord.live.ts`
 * holds the tools' handlers and merges them all. The agent also carries the shop's `Support` extension
 * (`lookup_order`, `refund_order`, `escalate`), which acts for the conversation's `Ticket` customer.
 *
 * - `set_reminder` (safe): creates a `Reminder` in the commit that answers the call, so a rerun creates nothing new.
 * - `set_customer` (safe): names the shop customer the conversation acts for. A demo: the model takes the user's
 *   word for it, so anyone can act for any customer. A real bot links accounts outside the model's reach.
 * - `open_ticket` (safe): creates an `OpenTicket`, which opens a ticket thread the bot answers every message in.
 */
import type * as Agent from "@effect-durable-harness/core/Agent";
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import { Support } from "@effect-durable-harness/example-shop/Support";
import * as Extension from "@effect-durable-harness/core/Extension";
import * as Harness from "@effect-durable-harness/core/Harness";
import type { ModelRef } from "@effect-durable-harness/core/Models";
import * as Section from "@effect-durable-harness/core/Section";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { CustomerId } from "../../protocol.ts";
import { OpenTicket } from "./tasks/open-ticket.ts";
import { Reminder } from "./tasks/reminder.ts";
import { Reply } from "./tasks/reply.ts";

/** The model every channel of this deployment uses: Gemini, or the fake model in tests. */
export class DiscordModel extends Context.Service<DiscordModel, { readonly ref: ModelRef }>()(
  "@effect-durable-harness/example-cloudflare-discord/server/agent/discord/DiscordModel",
) {}

/** The longest a reminder may wait: a week. */
export const MAX_REMINDER_SECONDS = 7 * 24 * 60 * 60;

export const SetReminder = AgentTool.make("set_reminder", {
  description:
    "Post a reminder to this Discord channel after a delay. Use it when someone asks to be reminded of something.",
  parameters: Schema.Struct({
    delaySeconds: Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: MAX_REMINDER_SECONDS })),
    text: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(500)),
  }),
  // The call's one effect is a commit with its result: a rerun finds it done.
  replay: "safe",
});

export const SetCustomer = AgentTool.make("set_customer", {
  description:
    "Set which shop customer this conversation is about, when the user says who they are (an ID like c-ada). " +
    "The order, refund and escalation tools act for this customer.",
  parameters: Schema.Struct({ customerId: CustomerId }),
  replay: "safe",
});

export const CreateTicket = AgentTool.make("open_ticket", {
  description:
    "Open a support ticket as a thread of this channel, where you answer every message. Use it when someone wants " +
    "help with an order or a refund, or asks for a ticket.",
  parameters: Schema.Struct({
    issue: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(300)),
  }),
  // Its one effect is a commit that creates the task with the call's result.
  replay: "safe",
});

const Preamble = Section.make(
  "preamble",
  () =>
    Effect.succeed(
      "You are a shop's assistant in Discord. Several people may talk to you: each message starts with the author's " +
        "name in brackets. Answer the latest message in at most a few short paragraphs, under 1,500 characters; " +
        "Discord markdown is fine. When someone asks to be reminded of something, call set_reminder. For orders and " +
        "refunds you need to know the customer: if nobody said it, ask for their customer ID and call set_customer. " +
        "Offer open_ticket for anything that needs several steps.",
    ),
  { tag: false },
);

export const Discord = Extension.make("discord", {
  tools: [SetReminder, SetCustomer, CreateTicket],
  tasks: [Reply, Reminder, OpenTicket],
  sections: [Preamble],
});

export const DiscordHarness = Harness.make("discord", { extensions: [Discord, Support] });

/** The agent every channel's conversation starts with. */
export const discordAgent = (model: ModelRef): Agent.AgentChange => ({
  model,
  thinkingLevel: "off",
  extensions: [Discord, Support],
});
