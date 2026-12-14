/**
 * `discord.reminder`: created by the `set_reminder` tool in the commit that answers the call. It sleeps until its
 * time (`sleepUntil`, holding no invocation: the object's alarm sits at the deadline and the object may be evicted
 * meanwhile), then posts to the channel as the bot.
 *
 * The post carries a nonce drawn when the task was created, with `enforce_nonce`, so a rerun after a crash or a timeout
 * gets Discord's first message back instead of a second one. Rate limits and outages back off durably.
 */
import * as Task from "@effect-durable-harness/core/Task";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { DiscordRest } from "../../DiscordRest.ts";
import { messageBody } from "../messages.ts";
import { decideRetry } from "./retry.ts";

export const Reminder = Task.make("discord.reminder", {
  version: 1,
  input: Schema.Struct({
    channelId: Schema.String,
    text: Schema.String,
    dueAt: Schema.Number,
    /** Drawn when the tool creates the task: unique across channels, as Discord scopes nonces to the bot. */
    nonce: Schema.String.check(Schema.isMaxLength(25)),
  }),
  checkpoint: Schema.Union([
    Schema.Struct({ phase: Schema.Literal("sleep") }),
    Schema.Struct({ phase: Schema.Literal("post"), attempt: Schema.Int }),
  ]),
  result: Schema.Struct({ messageId: Schema.String }),
  initial: () => ({ phase: "sleep" }),
});

export const ReminderLive = Reminder.toLayer(
  Effect.gen(function* () {
    const discord = yield* DiscordRest;
    return {
      phases: {
        sleep: (task, run) => run.sleepUntil(task.input.dueAt, { phase: "post", attempt: 0 }),
        post: (task, run) =>
          Effect.gen(function* () {
            const { attempt } = task.state.checkpoint;
            const posted = yield* discord
              .createMessage(
                task.input.channelId,
                messageBody({ text: `⏰ Reminder: ${task.input.text}`, nonce: task.input.nonce }),
              )
              .pipe(Effect.result);
            if (Result.isSuccess(posted))
              return yield* run.complete({ messageId: posted.success.id });
            const decision = decideRetry(posted.failure, attempt);
            if (Result.isFailure(decision)) return yield* run.fail(decision.failure);
            const now = yield* run.now;
            yield* run.sleepUntil(now + decision.success, { phase: "post", attempt: attempt + 1 });
          }),
      },
      abort: (_task, run) => run.aborted,
    };
  }),
);
