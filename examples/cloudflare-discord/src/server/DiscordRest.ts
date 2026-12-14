/**
 * Discord's REST API, as the agent sees it: the writes the bot makes. effect-durable-harness decides when and how
 * many times they run; what makes a repeat harmless is Discord's: a message carries a nonce Discord enforces, and a
 * message holds one thread.
 *
 * `DiscordRestLive` talks to `discord.com` with the bot token, or, with `DISCORD_API=fake`, to the stack's
 * `FakeDiscord` Worker over a service binding. Only this Layer knows which.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Data from "effect/Data";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import type * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import type * as HttpClientResponse from "effect/http/HttpClientResponse";
import { FakeDiscord } from "../fake/FakeDiscord.ts";
import { DiscordMessage, type MessageBody, RateLimited } from "../protocol.ts";

/** How long one write may take before it counts as unavailable. */
const REQUEST_TIMEOUT = Duration.seconds(15);
const API_BASE = "https://discord.com/api/v10";

/** Discord asked the bot to wait before writing again. */
export class RateLimitedReason extends Data.TaggedError("RateLimited")<{
  readonly retryAfterMs: number;
}> {
  override get message(): string {
    return `rate limited for ${this.retryAfterMs} ms`;
  }
}

/** Discord did not answer, answered late, or answered `5xx`; the same write again is safe. */
export class UnavailableReason extends Data.TaggedError("Unavailable")<{
  readonly message: string;
}> {}

/** Discord refused the write (`4xx`): an expired interaction token, a missing permission. Retrying will not help. */
export class RejectedReason extends Data.TaggedError("Rejected")<{
  readonly status: number;
  /** Discord's JSON error code, when the body had one (`160004`: the message already has a thread). */
  readonly code: number | null;
}> {
  override get message(): string {
    return `rejected with ${this.status}${this.code === null ? "" : ` (code ${this.code})`}`;
  }
}

/** Discord's error code for a thread started from a message that already has one. */
const THREAD_ALREADY_CREATED = 160_004;

/** A write Discord did not take. Handle one reason with `Effect.catchReason`. */
export class DiscordRequestFailed extends Data.TaggedError("DiscordRequestFailed")<{
  readonly reason: RateLimitedReason | UnavailableReason | RejectedReason;
}> {
  override get message(): string {
    return this.reason.message;
  }
}

export class DiscordRest extends Context.Service<
  DiscordRest,
  {
    /** Posts a message as the bot; with `enforce_nonce`, a nonce Discord has seen returns its first message. */
    readonly createMessage: (
      channelId: string,
      body: MessageBody,
    ) => Effect.Effect<DiscordMessage, DiscordRequestFailed>;
    /**
     * Starts a public thread from a message and answers the thread's ID, which is the message's. Starting it again
     * answers the same ID: Discord allows one thread per message.
     */
    readonly startThread: (
      channelId: string,
      messageId: string,
      name: string,
    ) => Effect.Effect<string, DiscordRequestFailed>;
    /** Shows "typing…" in a channel for up to ten seconds, or until the bot posts. Best effort: never fails. */
    readonly triggerTyping: (channelId: string) => Effect.Effect<void>;
  }
>()("@effect-durable-harness/example-cloudflare-discord/server/DiscordRest") {}

/** Sends one request to Discord, the real API or the fake: the one thing the two Layers differ in. */
type Send = (
  request: HttpClientRequest.HttpClientRequest,
) => Effect.Effect<
  HttpClientResponse.HttpClientResponse,
  HttpClientError.HttpClientError | HttpClientError.RequestError
>;

/** What starting a thread from a message sends. */
interface ThreadBody {
  readonly name: string;
  /** Minutes without a message before Discord archives the thread. */
  readonly auto_archive_duration: number;
}

const make = (send: Send, baseUrl: string, botToken: Redacted.Redacted<string>) => {
  const write = <A>(
    request: HttpClientRequest.HttpClientRequest,
    body: MessageBody | ThreadBody,
    schema: Schema.Decoder<A>,
  ) =>
    send(HttpClientRequest.bodyJsonUnsafe(request, body)).pipe(
      Effect.timeout(REQUEST_TIMEOUT),
      Effect.mapError(
        (error) =>
          new DiscordRequestFailed({ reason: new UnavailableReason({ message: error.message }) }),
      ),
      Effect.flatMap(decodeResponse(schema)),
    );
  const asBot = HttpClientRequest.setHeader("authorization", `Bot ${Redacted.value(botToken)}`);
  return DiscordRest.of({
    createMessage: (channelId, body) =>
      write(
        HttpClientRequest.post(`${baseUrl}/channels/${channelId}/messages`).pipe(asBot),
        body,
        DiscordMessage,
      ).pipe(
        Effect.withSpan("DiscordRest.createMessage", {
          attributes: { "discord.channel.id": channelId },
        }),
      ),
    startThread: (channelId, messageId, name) =>
      write(
        HttpClientRequest.post(
          `${baseUrl}/channels/${channelId}/messages/${messageId}/threads`,
        ).pipe(asBot),
        // A day without messages archives it; a new message unarchives it.
        { name, auto_archive_duration: 1_440 },
        ThreadChannel,
      ).pipe(
        Effect.map((thread) => thread.id),
        Effect.catchIf(
          (error) =>
            error.reason instanceof RejectedReason && error.reason.code === THREAD_ALREADY_CREATED,
          () => Effect.succeed(messageId),
        ),
        Effect.withSpan("DiscordRest.startThread", {
          attributes: { "discord.channel.id": channelId },
        }),
      ),
    triggerTyping: (channelId) =>
      send(HttpClientRequest.post(`${baseUrl}/channels/${channelId}/typing`).pipe(asBot)).pipe(
        Effect.timeout(REQUEST_TIMEOUT),
        Effect.ignore,
        Effect.withSpan("DiscordRest.triggerTyping", {
          attributes: { "discord.channel.id": channelId },
        }),
      ),
  });
};

/** The part of a thread Discord answers that the bot reads. */
const ThreadChannel = Schema.Struct({ id: Schema.String });

/** Discord's error body: a code that tells refusals apart. */
const ErrorBody = Schema.Struct({ code: Schema.Number });

/** Maps Discord's answer once, here: what was written, or the reason it was not. */
const decodeResponse =
  <A>(schema: Schema.Decoder<A>) =>
  (response: HttpClientResponse.HttpClientResponse) =>
    Effect.gen(function* () {
      if (response.status >= 200 && response.status < 300) {
        return yield* response.json.pipe(
          Effect.flatMap(Schema.decodeUnknownEffect(schema)),
          Effect.mapError(
            (error) =>
              new DiscordRequestFailed({
                reason: new UnavailableReason({ message: error.message }),
              }),
          ),
        );
      }
      if (response.status === 429) {
        const body = yield* response.json.pipe(
          Effect.flatMap(Schema.decodeUnknownEffect(RateLimited)),
          Effect.option,
        );
        // Without a readable body, a second is Discord's usual bucket reset.
        const seconds = Option.match(body, {
          onNone: () => 1,
          onSome: (limit) => limit.retry_after,
        });
        return yield* new DiscordRequestFailed({
          reason: new RateLimitedReason({ retryAfterMs: Math.ceil(seconds * 1_000) }),
        });
      }
      if (response.status >= 500) {
        return yield* new DiscordRequestFailed({
          reason: new UnavailableReason({ message: `status ${response.status}` }),
        });
      }
      const body = yield* response.json.pipe(
        Effect.flatMap(Schema.decodeUnknownEffect(ErrorBody)),
        Effect.option,
      );
      return yield* new DiscordRequestFailed({
        reason: new RejectedReason({
          status: response.status,
          code: Option.match(body, { onNone: () => null, onSome: (error) => error.code }),
        }),
      });
    });

/** Discord's API at `discord.com`, with the bot token from `DISCORD_BOT_TOKEN`. */
const layerDiscord = Layer.effect(
  DiscordRest,
  Effect.gen(function* () {
    const botToken = yield* Config.Redacted("DISCORD_BOT_TOKEN").pipe(Effect.orDie);
    const client = yield* HttpClient.HttpClient;
    return make((request) => client.execute(request), API_BASE, botToken);
  }),
).pipe(Layer.provide(FetchHttpClient.layer));

/** The stack's `FakeDiscord` Worker, over a service binding. */
const layerFake = Layer.effect(
  DiscordRest,
  Effect.gen(function* () {
    // At init, so Alchemy binds the fake to the Worker that hosts the objects.
    const post = yield* Cloudflare.Workers.Fetch(FakeDiscord);
    // Handlers run on the object's fibers, which carry the instance's RuntimeContext.
    return make(
      (request) => Host.withRuntimeContext(post(request)),
      "https://discord/api/v10",
      Redacted.make("fake"),
    );
  }),
).pipe(Layer.provide(Cloudflare.Workers.FetchBinding));

/** `DiscordRest` from the Worker's env: the fake with `DISCORD_API=fake`, Discord otherwise. */
export const DiscordRestLive = Layer.unwrap(
  Effect.map(Config.String("DISCORD_API").pipe(Config.withDefault("discord")), (api) =>
    api === "fake" ? layerFake : layerDiscord,
  ).pipe(Effect.orDie),
);
