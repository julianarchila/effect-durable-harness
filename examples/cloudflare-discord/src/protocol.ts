/**
 * What the Worker, its objects, the fake Discord API and the tests agree on: the part of Discord's Gateway and REST
 * payloads this example reads, and the fake API's ledger. Schemas only, so the tests import no runtime of the
 * Workers.
 */
import * as Schema from "effect/Schema";

/** A Discord ID: a snowflake, decimal digits. It names a `Channel` object. */
export const Snowflake = Schema.String.check(Schema.isPattern(/^\d{1,20}$/u));

/** The most Discord shows in one message. */
export const MESSAGE_LIMIT = 2_000;

/** A shop customer's ID, as the shop's database holds it (`c-ada`). */
export const CustomerId = Schema.String.check(Schema.isPattern(/^c-[a-z0-9-]{1,40}$/u));

/** The Gateway's frame: an opcode, its data, and for a dispatch the sequence number and event name. */
export const GatewayFrame = Schema.Struct({
  op: Schema.Int,
  d: Schema.Unknown,
  s: Schema.optionalKey(Schema.NullOr(Schema.Int)),
  t: Schema.optionalKey(Schema.NullOr(Schema.String)),
});
export type GatewayFrame = typeof GatewayFrame.Type;

/** A dispatched Gateway event: its name and data. The debug route injects these as the socket delivers them. */
export const GatewayEvent = Schema.Struct({ t: Schema.String, d: Schema.Unknown });
export type GatewayEvent = typeof GatewayEvent.Type;

const User = Schema.Struct({
  id: Snowflake,
  username: Schema.String,
  global_name: Schema.optionalKey(Schema.NullOr(Schema.String)),
  bot: Schema.optionalKey(Schema.Boolean),
});

/** `MESSAGE_CREATE`: the part of a new message the bot reads. In a DM there is no `guild_id`. */
export const MessageCreate = Schema.Struct({
  id: Snowflake,
  channel_id: Snowflake,
  guild_id: Schema.optionalKey(Snowflake),
  author: User,
  /** Empty for a message that does not mention the bot, unless the app has the Message Content intent. */
  content: Schema.String,
  mentions: Schema.Array(Schema.Struct({ id: Snowflake })),
  /** `0` for a message, `19` for a reply; others are system messages (joins, pins, thread starts). */
  type: Schema.Int,
});
export type MessageCreate = typeof MessageCreate.Type;

/** A ticket as the directory keeps it, under its thread's ID. */
export const TicketRecord = Schema.Struct({
  issue: Schema.String,
  /** The customer the parent channel's conversation named, if any: the thread starts with it. */
  customerId: Schema.NullOr(CustomerId),
});
export type TicketRecord = typeof TicketRecord.Type;

/** A message the bot answers, as the `Gateway` hands it to its channel's object. */
export const ChannelMessage = Schema.Struct({
  /** The message's ID: the Gateway's replay of it carries the same one, and it names the submission. */
  messageId: Snowflake,
  channelId: Snowflake,
  /** `null` in a DM. */
  guildId: Schema.NullOr(Snowflake),
  author: Schema.String,
  content: Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(4_000)),
  /** The ticket when the channel is a ticket's thread. */
  ticket: Schema.NullOr(TicketRecord),
});
export type ChannelMessage = typeof ChannelMessage.Type;

/** What `Channel.receive` did with a message: a new submission, or the one the same message already made. */
export const ReceiveResult = Schema.Struct({
  status: Schema.Literals(["accepted", "duplicate"]),
});
export type ReceiveResult = typeof ReceiveResult.Type;

/** The body of a message the bot writes. Mentions are never parsed: a model's `@everyone` stays text. */
export const MessageBody = Schema.Struct({
  content: Schema.String.check(Schema.isMaxLength(MESSAGE_LIMIT)),
  allowed_mentions: Schema.Struct({ parse: Schema.Array(Schema.String) }),
  /** A second create with the same nonce returns the first message: Discord enforces it with `enforce_nonce`. */
  nonce: Schema.String.check(Schema.isMaxLength(25)),
  enforce_nonce: Schema.Boolean,
  /** Answers a message; `fail_if_not_exists: false` posts anyway when it was deleted. */
  message_reference: Schema.optionalKey(
    Schema.Struct({ message_id: Snowflake, fail_if_not_exists: Schema.Boolean }),
  ),
});
export type MessageBody = typeof MessageBody.Type;

/** The part of a Discord message the bot reads back. */
export const DiscordMessage = Schema.Struct({
  id: Snowflake,
  channel_id: Snowflake,
  content: Schema.String,
});
export type DiscordMessage = typeof DiscordMessage.Type;

/** Discord's `429` body: how long to wait, in seconds. */
export const RateLimited = Schema.Struct({ retry_after: Schema.Number });

/** The faults the fake API injects for one target: rate-limit the next `rateLimitFirst` writes, answer after `delayMs`. */
export const FakeFaults = Schema.Struct({
  rateLimitFirst: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 100 })),
  delayMs: Schema.Int.check(Schema.isBetween({ minimum: 0, maximum: 60_000 })),
});
export type FakeFaults = typeof FakeFaults.Type;

/** One write the fake API saw, in arrival order. */
export const FakeAttempt = Schema.Struct({
  kind: Schema.Literals(["message", "thread"]),
  outcome: Schema.Literals(["written", "duplicate", "rate-limited"]),
  nonce: Schema.NullOr(Schema.String),
  content: Schema.String,
  at: Schema.Number,
});

/** A message (or thread) the fake API holds; `replyTo` is the message it answers. */
export const FakeMessage = Schema.Struct({
  id: Snowflake,
  channel_id: Snowflake,
  content: Schema.String,
  replyTo: Schema.NullOr(Snowflake),
});
export type FakeMessage = typeof FakeMessage.Type;

/**
 * `GET /ledger/:target` on the fake API: a target's writes and what they made. The target is `channel:<id>` for the
 * bot's messages in a channel, or `thread:<messageId>` for the thread started from a message.
 */
export const FakeLedger = Schema.Struct({
  attempts: Schema.Array(FakeAttempt),
  messages: Schema.Array(FakeMessage),
});
export type FakeLedger = typeof FakeLedger.Type;
