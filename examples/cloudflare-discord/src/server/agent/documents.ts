/**
 * The channel's conversation document, committed with the transcript: which Discord channel the conversation is,
 * and which reply answered each message.
 */
import * as Doc from "@effect-durable-harness/core/Doc";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

/** The bot's reply to one message. */
export const ReplyRecord = Schema.Struct({
  /** The answer's entry ID; `null` when the agent gave none and the bot said so. */
  answer: Schema.NullOr(Schema.Number),
  replyId: Schema.String,
});

/**
 * Version 1, from when the bot answered `/ask`: a reply was the edited interaction response or a channel post.
 * Channels a deployed bot answered then still hold it.
 */
const ChannelStateV1 = Schema.Struct({
  channelId: Schema.optionalKey(Schema.String),
  replies: Schema.Record(
    Schema.String,
    Schema.Struct({ answer: Schema.NullOr(Schema.Number), messageId: Schema.String }),
  ),
});
const decodeV1 = Schema.decodeUnknownOption(ChannelStateV1);

export const ChannelState = Doc.make("discord.channel", {
  // 2: replies record the reply's message ID as `replyId`, with no `via`; `guildId` and `ticket` are new.
  version: 2,
  scope: "conversation",
  history: "latest",
  fork: "initial",
  schema: Schema.Struct({
    channelId: Schema.optionalKey(Schema.String),
    guildId: Schema.optionalKey(Schema.String),
    /** The ticket this channel is, when it is a ticket's thread: `open_ticket` refuses to nest one. */
    ticket: Schema.optionalKey(Schema.Struct({ issue: Schema.String })),
    /** One per answered message, keyed by its ID, written in the commit that completes the reply. */
    replies: Schema.Record(Schema.String, ReplyRecord),
  }),
  initial: () => ({ replies: {} }),
  // A version 1 value keeps its channel and replies; one that is not version 1's shape starts over.
  migrate: (value) =>
    Option.match(decodeV1(value), {
      onNone: () => ({ replies: {} }),
      onSome: (old) => {
        const replies = Object.fromEntries(
          Object.entries(old.replies).map(([id, reply]) => [
            id,
            { answer: reply.answer, replyId: reply.messageId },
          ]),
        );
        return old.channelId === undefined ? { replies } : { channelId: old.channelId, replies };
      },
    }),
  // One key per answered message: a base every 31 changes keeps a cold load short.
  checkpointWhen: (_value, _ops, info) => info.deltasSinceBase >= 31,
});
