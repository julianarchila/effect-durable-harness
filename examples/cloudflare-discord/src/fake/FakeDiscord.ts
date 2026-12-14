/**
 * A stand-in for the Discord REST routes the bot writes to, as a second Worker in the test stack. It knows nothing
 * of effect-durable-harness, and answers as Discord does:
 *
 * - `POST /api/v10/channels/:channelId/messages` with `Authorization: Bot …`: posts a message; with
 *   `enforce_nonce`, a nonce it already has returns the first message.
 * - `POST /api/v10/channels/:channelId/messages/:messageId/threads`: starts a thread from a message, whose ID is the
 *   message's; a second start is `400` with code `160004`.
 * - `POST /api/v10/channels/:channelId/typing`: `204`.
 * - `429` with `{ retry_after }` (seconds) for a write it rate-limits on purpose.
 *
 * And, for the tests:
 *
 * - `GET /ledger/:target`: a target's writes and what they made; `channel:<id>` or `thread:<messageId>`.
 * - `PUT /faults/:target` with `FakeFaults`: rate-limit the target's next writes, or answer them late.
 *
 * Each target is a `FakeLedger` Durable Object, so its writes are counted and deduplicated in one place.
 */
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Random from "effect/Random";
import * as Schema from "effect/Schema";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import {
  FakeAttempt,
  FakeFaults,
  type FakeLedger,
  FakeMessage,
  MessageBody,
  Snowflake,
} from "../protocol.ts";

/** A message as the ledger keeps it: with the nonce Discord deduplicates by, set only under `enforce_nonce`. */
const StoredMessage = Schema.Struct({ ...FakeMessage.fields, nonce: Schema.NullOr(Schema.String) });
type StoredMessage = typeof StoredMessage.Type;

const LedgerState = Schema.Struct({
  faults: FakeFaults,
  attempts: Schema.Array(FakeAttempt),
  messages: Schema.Array(StoredMessage),
});
type LedgerState = typeof LedgerState.Type;

const EMPTY: LedgerState = {
  faults: { rateLimitFirst: 0, delayMs: 0 },
  attempts: [],
  messages: [],
};

/** A write the ledger takes: a message, or a thread with a name and the ID of the message it starts from. */
export type FakeWrite =
  | { readonly kind: "message"; readonly channelId: string; readonly body: MessageBody }
  | { readonly kind: "thread"; readonly threadId: string; readonly name: string };

/** What a write did; `delayMs` is how long the Worker waits before it answers. */
export type WriteResult =
  | { readonly outcome: "rate-limited" }
  | {
      readonly outcome: "written" | "duplicate";
      readonly message: FakeMessage;
      readonly delayMs: number;
    };

const STATE_KEY = "ledger";
/** Fake message IDs: a recent-looking snowflake, unique across every ledger. */
const SNOWFLAKE_BASE = 1_300_000_000_000_000_000n;

/** One target's messages. */
export class FakeLedgerObject extends Cloudflare.DurableObject<FakeLedgerObject>()(
  "FakeLedger",
  // Alchemy's two-phase constructor: nothing to capture per isolate, so the outer Effect only returns the inner.
  Effect.succeed(
    Effect.gen(function* () {
      const state = yield* Cloudflare.DurableObjectState;
      const load = state.storage.get(STATE_KEY).pipe(
        Effect.flatMap((stored) =>
          stored === undefined
            ? Effect.succeed(EMPTY)
            : Schema.decodeUnknownEffect(LedgerState)(stored),
        ),
        Effect.orDie,
      );
      const save = (next: LedgerState) => state.storage.put(STATE_KEY, next);
      return {
        configure: (faults: FakeFaults) =>
          Effect.gen(function* () {
            const current = yield* load;
            // Faults count from now: earlier writes do not use them up.
            yield* save({
              ...current,
              faults: {
                ...faults,
                rateLimitFirst: faults.rateLimitFirst + current.attempts.length,
              },
            });
          }),
        write: (write: FakeWrite) =>
          Effect.gen(function* () {
            const current = yield* load;
            const at = yield* Clock.currentTimeMillis;
            const nonce =
              write.kind === "message" && write.body.enforce_nonce ? write.body.nonce : null;
            // A thread's ledger holds one thread; a channel's, one message per nonce.
            const existing =
              write.kind === "thread"
                ? current.messages[0]
                : current.messages.find((message) => nonce !== null && message.nonce === nonce);
            const limited =
              existing === undefined && current.attempts.length < current.faults.rateLimitFirst;
            const outcome = limited
              ? "rate-limited"
              : existing === undefined
                ? "written"
                : "duplicate";
            const content = write.kind === "message" ? write.body.content : write.name;
            const attempt = { kind: write.kind, outcome, nonce, content, at } as const;
            const id =
              write.kind === "thread"
                ? write.threadId
                : String(
                    SNOWFLAKE_BASE +
                      BigInt(at) * 1_000n +
                      BigInt(yield* Random.nextIntBetween(0, 999)),
                  );
            const written: StoredMessage = {
              id,
              channel_id: write.kind === "message" ? write.channelId : write.threadId,
              content,
              replyTo:
                write.kind === "message"
                  ? (write.body.message_reference?.message_id ?? null)
                  : null,
              nonce,
            };
            yield* save({
              ...current,
              attempts: [...current.attempts, attempt],
              messages: outcome === "written" ? [...current.messages, written] : current.messages,
            });
            if (outcome === "rate-limited") return { outcome } satisfies WriteResult;
            return {
              outcome,
              message: toMessage(existing ?? written),
              delayMs: current.faults.delayMs,
            } satisfies WriteResult;
          }),
        read: () =>
          Effect.map(
            load,
            (current): FakeLedger => ({
              attempts: current.attempts,
              messages: current.messages.map(toMessage),
            }),
          ),
      };
    }),
  ),
) {}

const toMessage = (message: StoredMessage): FakeMessage => ({
  id: message.id,
  channel_id: message.channel_id,
  content: message.content,
  replyTo: message.replyTo,
});

const messagesRoute = /^\/api\/v10\/channels\/(\d+)\/messages$/u;
const threadRoute = /^\/api\/v10\/channels\/(\d+)\/messages\/(\d+)\/threads$/u;
const typingRoute = /^\/api\/v10\/channels\/(\d+)\/typing$/u;
const ledgerRoute = /^\/ledger\/([^/]+)$/u;
const faultsRoute = /^\/faults\/([^/]+)$/u;

const isSnowflake = Schema.is(Snowflake);
const ThreadBody = Schema.Struct({ name: Schema.String });

/**
 * The Worker's tag: `src/server/DiscordRest.ts` imports only this to bind it, so the bot's bundle leaves out the
 * implementation below (Alchemy's tagged Worker, tree-shaken `.make()`).
 */
export class FakeDiscord extends Cloudflare.Worker<FakeDiscord, {}>()("FakeDiscord") {}

// The default export is the Worker's entry point.
export default FakeDiscord.make(
  { main: import.meta.url },
  Effect.gen(function* () {
    const ledgers = yield* FakeLedgerObject;
    const answer = (target: string, write: FakeWrite) =>
      Effect.gen(function* () {
        const result = yield* ledgers.getByName(target).write(write);
        if (result.outcome === "rate-limited") {
          return yield* HttpServerResponse.json(
            { message: "You are being rate limited.", retry_after: 0.25, global: false },
            { status: 429 },
          );
        }
        // The write is already recorded: a caller cut off now must write again.
        if (result.delayMs > 0) yield* Effect.sleep(result.delayMs);
        if (write.kind === "thread" && result.outcome === "duplicate") {
          return yield* HttpServerResponse.json(
            { message: "A thread has already been created for this message", code: 160_004 },
            { status: 400 },
          );
        }
        return yield* HttpServerResponse.json(result.message);
      });
    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        const path = new URL(request.url, "http://discord").pathname;
        const isBot = (request.headers["authorization"] ?? "").startsWith("Bot ");
        const messages = messagesRoute.exec(path);
        const thread = threadRoute.exec(path);
        const typing = typingRoute.exec(path);
        if ((messages ?? thread ?? typing) !== null && request.method === "POST" && !isBot) {
          return yield* HttpServerResponse.json({ message: "401: Unauthorized" }, { status: 401 });
        }
        if (messages !== null && request.method === "POST") {
          const body = yield* request.json.pipe(
            Effect.flatMap(Schema.decodeUnknownEffect(MessageBody)),
            Effect.option,
          );
          if (Option.isNone(body)) {
            return yield* HttpServerResponse.json(
              { message: "Invalid Form Body" },
              { status: 400 },
            );
          }
          const channelId = messages[1] ?? "";
          return yield* answer(`channel:${channelId}`, {
            kind: "message",
            channelId,
            body: body.value,
          });
        }
        if (thread !== null && request.method === "POST") {
          const body = yield* request.json.pipe(
            Effect.flatMap(Schema.decodeUnknownEffect(ThreadBody)),
            Effect.option,
          );
          if (Option.isNone(body)) {
            return yield* HttpServerResponse.json(
              { message: "Invalid Form Body" },
              { status: 400 },
            );
          }
          const threadId = thread[2] ?? "";
          return yield* answer(`thread:${threadId}`, {
            kind: "thread",
            threadId,
            name: body.value.name,
          });
        }
        if (typing !== null && request.method === "POST")
          return HttpServerResponse.empty({ status: 204 });
        const ledger = ledgerRoute.exec(path);
        const target = decodeURIComponent(ledger?.[1] ?? "");
        if (ledger !== null && isTarget(target) && request.method === "GET") {
          return yield* HttpServerResponse.json(yield* ledgers.getByName(target).read());
        }
        const faults = faultsRoute.exec(path);
        const faulted = decodeURIComponent(faults?.[1] ?? "");
        if (faults !== null && isTarget(faulted) && request.method === "PUT") {
          const body = yield* request.json.pipe(
            Effect.flatMap(Schema.decodeUnknownEffect(FakeFaults)),
            Effect.option,
          );
          if (Option.isNone(body)) {
            return yield* HttpServerResponse.json(
              { error: "Expected FakeFaults" },
              { status: 400 },
            );
          }
          yield* ledgers.getByName(faulted).configure(body.value);
          return HttpServerResponse.empty({ status: 204 });
        }
        return yield* HttpServerResponse.json({ message: "404: Not Found" }, { status: 404 });
      }),
    };
  }),
);

const isTarget = (target: string): boolean => {
  const [kind, id] = target.split(":");
  return (kind === "channel" || kind === "thread") && isSnowflake(id ?? "");
};
