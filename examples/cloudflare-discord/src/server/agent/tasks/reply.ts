/**
 * `discord.reply`: answers one message. It submits the message, waits for the agent's answer, and posts it as a
 * reply to the message.
 *
 * ```text
 * answer: typing ──► submit ──► await ──► deliver: post reply (nonce = message ID) ──► record the reply
 *                    ▲ rerun: the same requestId returns the same submission
 *                                         ▲ rerun, 429 or 5xx: the same post again, after a durable backoff
 * ```
 *
 * The post comes before the commit that records it, so a crash between the two posts again. Discord makes that
 * harmless: the reply carries the message's ID as its nonce, with `enforce_nonce`, and a nonce Discord has seen
 * returns the first reply. Discord remembers nonces for a few minutes only.
 */
import { EntryId } from "@effect-durable-harness/core/Ids";
import * as Task from "@effect-durable-harness/core/Task";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { DiscordRest } from "../../DiscordRest.ts";
import { ChannelState } from "../documents.ts";
import { assistantText, messageBody, NO_ANSWER } from "../messages.ts";
import { decideRetry } from "./retry.ts";

export const Reply = Task.make("discord.reply", {
  version: 1,
  input: Schema.Struct({
    messageId: Schema.String,
    channelId: Schema.String,
    /** The submission's request ID, `message:<id>`, which `Channel.receive` admitted. */
    requestId: Schema.String,
    content: Schema.String,
  }),
  checkpoint: Schema.Union([
    Schema.Struct({ phase: Schema.Literal("answer") }),
    Schema.Struct({
      phase: Schema.Literal("deliver"),
      /** The answer's entry ID; `null` when the agent gave none and the bot says so. */
      answer: Schema.NullOr(Schema.Number),
      attempt: Schema.Int,
    }),
  ]),
  result: Schema.Struct({ replyId: Schema.String }),
  initial: () => ({ phase: "answer" }),
});

export const ReplyLive = Reply.toLayer(
  Effect.gen(function* () {
    const discord = yield* DiscordRest;
    return {
      phases: {
        answer: (task, run) =>
          Effect.gen(function* () {
            yield* discord.triggerTyping(task.input.channelId);
            const conversation = yield* run.requireConversation(run.conversationId);
            const submission = yield* conversation.submit({
              type: "input",
              content: task.input.content,
              requestId: task.input.requestId,
              whenBusy: "followUp",
            });
            const settled = yield* submission.await;
            const answer =
              settled.status === "done" && settled.type !== "write" ? settled.answer : null;
            yield* run.next({ phase: "deliver", answer, attempt: 0 });
          }),
        deliver: (task, run) =>
          Effect.gen(function* () {
            const { answer, attempt } = task.state.checkpoint;
            let text = NO_ANSWER;
            if (answer !== null) {
              const entry = yield* run.entry(EntryId.make(answer));
              // Never sent empty: Discord refuses an empty message, and a retry would not change it.
              if (Option.isNone(entry)) {
                return yield* run.fail(
                  `answer entry ${answer} is not visible from the conversation`,
                );
              }
              text = (entry.value.model ?? []).map(assistantText).join("\n");
            }
            const posted = yield* discord
              .createMessage(
                task.input.channelId,
                // The message's ID: unique across every channel, stable across reruns, within 25 characters.
                messageBody({ text, nonce: task.input.messageId, replyTo: task.input.messageId }),
              )
              .pipe(Effect.result);
            if (Result.isSuccess(posted)) {
              const replyId = posted.success.id;
              return yield* run.complete(
                { replyId },
                Effect.map(ChannelState.get(run.conversationId), (channel) => {
                  channel.replies[task.input.messageId] = { answer, replyId };
                }),
              );
            }
            const decision = decideRetry(posted.failure, attempt);
            if (Result.isFailure(decision)) return yield* run.fail(decision.failure);
            const now = yield* run.now;
            yield* run.sleepUntil(now + decision.success, {
              phase: "deliver",
              answer,
              attempt: attempt + 1,
            });
          }),
      },
      abort: (_task, run) => run.aborted,
    };
  }),
);
