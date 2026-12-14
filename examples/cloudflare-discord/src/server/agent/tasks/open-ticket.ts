/**
 * `discord.open-ticket`: created by the `open_ticket` tool in the commit that answers the call. It opens a support
 * ticket as a thread of the channel, in three phases, each repeatable:
 *
 * ```text
 * announce: post "🎫 Ticket: …" (nonce) ──► thread: record the ticket, start the thread ──► welcome: post (nonce)
 * ```
 *
 * The thread is started from the announcement, so its ID is the announcement's, and Discord allows one thread per
 * message: a rerun finds it. The ticket is recorded before the thread exists, so the `Gateway` answers in the thread
 * from its first message.
 */
import * as Task from "@effect-durable-harness/core/Task";
import * as Effect from "effect/Effect";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import { CustomerId } from "../../../protocol.ts";
import { Directory } from "../../Directory.ts";
import { type DiscordRequestFailed, DiscordRest } from "../../DiscordRest.ts";
import { messageBody } from "../messages.ts";
import { decideRetry } from "./retry.ts";

/** The most Discord takes in a thread's name. */
const THREAD_NAME_LIMIT = 100;

export const OpenTicket = Task.make("discord.open-ticket", {
  version: 1,
  input: Schema.Struct({
    channelId: Schema.String,
    issue: Schema.String,
    customerId: Schema.NullOr(CustomerId),
    /** Drawn when the tool creates the task: unique across channels, as Discord scopes nonces to the bot. */
    nonce: Schema.String.check(Schema.isMaxLength(24)),
  }),
  checkpoint: Schema.Union([
    Schema.Struct({ phase: Schema.Literal("announce"), attempt: Schema.Int }),
    Schema.Struct({
      phase: Schema.Literal("thread"),
      threadId: Schema.String,
      attempt: Schema.Int,
    }),
    Schema.Struct({
      phase: Schema.Literal("welcome"),
      threadId: Schema.String,
      attempt: Schema.Int,
    }),
  ]),
  result: Schema.Struct({ threadId: Schema.String }),
  initial: () => ({ phase: "announce", attempt: 0 }),
});

export const OpenTicketLive = OpenTicket.toLayer(
  Effect.gen(function* () {
    const discord = yield* DiscordRest;
    const directory = yield* Directory;
    return {
      phases: {
        announce: (task, run) =>
          Effect.gen(function* () {
            const { attempt } = task.state.checkpoint;
            const posted = yield* discord
              .createMessage(
                task.input.channelId,
                messageBody({
                  text: `🎫 Ticket: ${task.input.issue}`,
                  nonce: `${task.input.nonce}a`,
                }),
              )
              .pipe(Effect.result);
            if (Result.isSuccess(posted)) {
              return yield* run.next({ phase: "thread", threadId: posted.success.id, attempt: 0 });
            }
            yield* retryLater(run, posted.failure, attempt, {
              phase: "announce",
              attempt: attempt + 1,
            });
          }),
        thread: (task, run) =>
          Effect.gen(function* () {
            const { threadId, attempt } = task.state.checkpoint;
            yield* directory.recordTicket(threadId, {
              issue: task.input.issue,
              customerId: task.input.customerId,
            });
            const started = yield* discord
              .startThread(task.input.channelId, threadId, threadName(task.input.issue))
              .pipe(Effect.result);
            if (Result.isSuccess(started)) {
              return yield* run.next({ phase: "welcome", threadId: started.success, attempt: 0 });
            }
            yield* retryLater(run, started.failure, attempt, {
              phase: "thread",
              threadId,
              attempt: attempt + 1,
            });
          }),
        welcome: (task, run) =>
          Effect.gen(function* () {
            const { threadId, attempt } = task.state.checkpoint;
            const posted = yield* discord
              .createMessage(
                threadId,
                messageBody({
                  text: "Ticket opened. Tell me here what you need: I answer every message in this thread.",
                  nonce: `${task.input.nonce}w`,
                }),
              )
              .pipe(Effect.result);
            if (Result.isSuccess(posted)) return yield* run.complete({ threadId });
            yield* retryLater(run, posted.failure, attempt, {
              phase: "welcome",
              threadId,
              attempt: attempt + 1,
            });
          }),
      },
      abort: (_task, run) => run.aborted,
    };
  }),
);

/** Fails the task, or sleeps the backoff `decideRetry` picks and resumes at `checkpoint`. */
const retryLater = <S>(
  run: {
    readonly now: Task.TaskRuntime<unknown, S, unknown>["now"];
    readonly fail: Task.TaskRuntime<unknown, S, unknown>["fail"];
    readonly sleepUntil: Task.TaskRuntime<unknown, S, unknown>["sleepUntil"];
  },
  error: DiscordRequestFailed,
  attempt: number,
  checkpoint: S,
) =>
  Effect.gen(function* () {
    const decision = decideRetry(error, attempt);
    if (Result.isFailure(decision)) return yield* run.fail(decision.failure);
    const now = yield* run.now;
    yield* run.sleepUntil(now + decision.success, checkpoint);
  });

/** A thread name Discord accepts: the issue, cut by code point to Discord's limit. */
const threadName = (issue: string): string =>
  Array.from(issue.trim() || "Support ticket")
    .slice(0, THREAD_NAME_LIMIT)
    .join("");
