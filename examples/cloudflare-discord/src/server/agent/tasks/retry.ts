/**
 * When a task writes to Discord again after a failed write: the policy both tasks share. A pure function, so each
 * task sleeps the delay durably (`sleepUntil`) instead of holding its invocation.
 */
import * as Result from "effect/Result";
import { type DiscordRequestFailed, RateLimitedReason, RejectedReason } from "../../DiscordRest.ts";

/** Writes per message before the task fails: about 13 minutes of backoff in all. */
export const MAX_ATTEMPTS = 10;
const BACKOFF_BASE_MS = 1_000;
const BACKOFF_MAX_MS = 5 * 60_000;

/**
 * How long to wait before writing again, or why to give up. A rate limit waits at least as long as Discord asked;
 * an outage backs off exponentially; a refusal, or the last attempt, gives up.
 */
export const decideRetry = (
  error: DiscordRequestFailed,
  attempt: number,
): Result.Result<number, string> => {
  const { reason } = error;
  if (reason instanceof RejectedReason || attempt + 1 >= MAX_ATTEMPTS) {
    return Result.fail(`Discord: ${error.message} (attempt ${attempt + 1})`);
  }
  const backoff = Math.min(BACKOFF_BASE_MS * 2 ** attempt, BACKOFF_MAX_MS);
  return Result.succeed(
    reason instanceof RateLimitedReason ? Math.max(reason.retryAfterMs, backoff) : backoff,
  );
};
