/**
 * The handlers of every tool and task `DiscordHarness` declares, the shop's `Support` included. A missing handler
 * stays in the agent's requirements and fails to compile where `Channel.ts` provides this Layer. The tasks require
 * `DiscordRest` and `Directory`; the shop's handlers require its services.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import { Ticket } from "@effect-durable-harness/example-shop/Support";
import { SupportHandlers } from "@effect-durable-harness/example-shop/SupportLive";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";
import { CreateTicket, SetCustomer, SetReminder } from "./discord.ts";
import { ChannelState } from "./documents.ts";
import { OpenTicket, OpenTicketLive } from "./tasks/open-ticket.ts";
import { Reminder, ReminderLive } from "./tasks/reminder.ts";
import { ReplyLive } from "./tasks/reply.ts";

/**
 * A nonce for the messages a task posts: unique across every channel, as Discord scopes nonces to the bot, and short
 * enough for a one-letter suffix within Discord's 25 characters. Drawn on each run of a call, but only the run whose
 * commit lands creates the task: a rerun finds the call done.
 */
const drawNonce = Effect.map(
  Effect.all([Random.nextIntBetween(0, 2 ** 31), Random.nextIntBetween(0, 2 ** 31)]),
  ([high, low]) => `n${high.toString(36)}${low.toString(36)}`,
);

const SetReminderLive = SetReminder.toLayer(({ delaySeconds, text }, call) =>
  Effect.gen(function* () {
    const dueAt = (yield* Clock.currentTimeMillis) + delaySeconds * 1_000;
    const nonce = yield* drawNonce;
    // One commit: the reminder and the call's result, with the transcript.
    return yield* call.commit(
      Effect.gen(function* () {
        const channel = yield* ChannelState.get(call.conversationId);
        if (channel.channelId === undefined) {
          return AgentTool.text("refused: this conversation is not a Discord channel");
        }
        yield* Reminder.create(
          { channelId: channel.channelId, text, dueAt, nonce },
          { ownership: { kind: "conversation" }, background: true },
        );
        return AgentTool.text(`reminder set for ${DateTime.formatIso(DateTime.makeUnsafe(dueAt))}`);
      }),
    );
  }),
);

// The shop's tools act for the `Ticket`'s customer: the channel is the ticket, the user's word the customer.
const SetCustomerLive = SetCustomer.toLayer(({ customerId }, call) =>
  call.commit(
    Effect.gen(function* () {
      const channel = yield* ChannelState.get(call.conversationId);
      const ticket = yield* Ticket.get(call.conversationId);
      if (channel.channelId !== undefined) ticket.ticketId ??= channel.channelId;
      ticket.customerId = customerId;
      return AgentTool.text(`acting for customer ${customerId}`);
    }),
  ),
);

const CreateTicketLive = CreateTicket.toLayer(({ issue }, call) =>
  Effect.gen(function* () {
    const nonce = yield* drawNonce;
    return yield* call.commit(
      Effect.gen(function* () {
        const channel = yield* ChannelState.get(call.conversationId);
        if (channel.channelId === undefined || channel.guildId === undefined) {
          return AgentTool.text("refused: tickets are threads of a server channel, not of a DM");
        }
        if (channel.ticket !== undefined) {
          return AgentTool.text("refused: this thread is already a ticket");
        }
        const ticket = yield* Ticket.get(call.conversationId);
        yield* OpenTicket.create(
          { channelId: channel.channelId, issue, customerId: ticket.customerId ?? null, nonce },
          { ownership: { kind: "conversation" }, background: true },
        );
        return AgentTool.text("opening a ticket thread; it appears in this channel in a moment");
      }),
    );
  }),
);

export const DiscordHandlers = Layer.mergeAll(
  SetReminderLive,
  SetCustomerLive,
  CreateTicketLive,
  ReplyLive,
  ReminderLive,
  OpenTicketLive,
  SupportHandlers,
);
