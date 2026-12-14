// HTTP clients of the bot's Worker, the fake Discord API and the payment gateway, as the tests drive them: Gateway
// events in through the debug route, REST writes out to the fake.
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import { identity } from "effect/Function";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import { RefundLedger } from "@effect-durable-harness/example-shop/protocol";
import { type FakeFaults, FakeLedger, GatewayEvent, type MessageCreate } from "../src/protocol.ts";

const base = (url: string) => url.replace(/\/+$/, "");

/** The bot's user ID: its application's ID. */
export const BOT_ID = "1100000000000000001";
export const GUILD_ID = "1100000000000000002";
const DISCORD_EPOCH = 1_420_070_400_000n;
let sequence = 0;

/** A fresh snowflake, so each test has its own channels and messages. */
export const snowflake = Effect.map(Clock.currentTimeMillis, (now) =>
  String(
    ((BigInt(now) - DISCORD_EPOCH) << 22n) |
      (BigInt(process.pid % 1024) << 12n) |
      BigInt(sequence++ % 4096),
  ),
);

/** A message as the Gateway's `MESSAGE_CREATE` carries it: in a server channel unless `dm`. */
export const message = Effect.fnUntraced(function* (
  channelId: string,
  content: string,
  options: {
    readonly author?: string;
    readonly mention?: boolean;
    readonly dm?: boolean;
    readonly bot?: boolean;
  } = {},
) {
  const id = yield* snowflake;
  const author = options.author ?? "ada";
  const mention = options.mention ?? true;
  const common = {
    id,
    channel_id: channelId,
    author: {
      id: author === "ada" ? "1100000000000000003" : "1100000000000000004",
      username: author,
      bot: options.bot ?? false,
    },
    content: mention ? `<@${BOT_ID}> ${content}` : content,
    mentions: mention ? [{ id: BOT_ID }] : [],
    type: 0,
  };
  return identity<MessageCreate>(options.dm === true ? common : { ...common, guild_id: GUILD_ID });
});

// A fresh deployment can answer 404 / error 1042 for a few seconds.
const retryFresh = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  Effect.retry(effect, { schedule: Schedule.spaced("1 second"), times: 30 });

const DispatchResult = Schema.Union([
  Schema.Struct({ _tag: Schema.Literal("Ignored"), reason: Schema.String }),
  Schema.Struct({
    _tag: Schema.Literal("Delivered"),
    status: Schema.Literals(["accepted", "duplicate"]),
  }),
]);

const encodeEvent = Schema.encodeEffect(Schema.fromJsonString(GatewayEvent));

/** Hands a `MESSAGE_CREATE` to the Gateway, as its socket would. */
export const dispatch = (api: string, created: MessageCreate) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const body = yield* encodeEvent({ t: "MESSAGE_CREATE", d: created });
    const response = yield* client
      .execute(
        HttpClientRequest.post(`${base(api)}/gateway/dispatch`).pipe(
          HttpClientRequest.bodyText(body, "application/json"),
        ),
      )
      .pipe(Effect.flatMap(HttpClientResponse.filterStatusOk), retryFresh);
    return yield* HttpClientResponse.schemaBodyJson(DispatchResult)(response);
  }).pipe(Effect.orDie);

/** What the fake Discord API holds for a target: `channel:<id>` or `thread:<message id>`. */
export const ledger = (discord: string, target: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client
      .get(`${base(discord)}/ledger/${encodeURIComponent(target)}`)
      .pipe(Effect.flatMap(HttpClientResponse.filterStatusOk), retryFresh);
    return yield* HttpClientResponse.schemaBodyJson(FakeLedger)(response);
  }).pipe(Effect.orDie);

/** Makes the fake API rate-limit a target's next writes, or answer them late. */
export const injectFaults = (discord: string, target: string, faults: FakeFaults) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    yield* client
      .execute(
        HttpClientRequest.put(`${base(discord)}/faults/${encodeURIComponent(target)}`).pipe(
          HttpClientRequest.bodyJsonUnsafe(faults),
        ),
      )
      .pipe(
        Effect.flatMap(HttpClientResponse.filterStatus((status) => status === 204)),
        retryFresh,
      );
  }).pipe(Effect.orDie);

/** The payment gateway's refunds of one charge. */
export const refunds = (gateway: string, chargeId: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client
      .get(`${base(gateway)}/refunds/${chargeId}`)
      .pipe(Effect.flatMap(HttpClientResponse.filterStatusOk), retryFresh);
    return (yield* HttpClientResponse.schemaBodyJson(RefundLedger)(response)).refunds;
  }).pipe(Effect.orDie);

/** The part of `Channel.inspect` the tests read. */
const Inspection = Schema.Struct({
  now: Schema.Number,
  alarm: Schema.NullOr(Schema.Number),
  tasks: Schema.Array(
    Schema.Struct({
      kind: Schema.String,
      state: Schema.String,
      until: Schema.NullOr(Schema.Number),
    }),
  ),
  transcript: Schema.Array(Schema.String),
  channel: Schema.NullOr(
    Schema.Struct({
      channelId: Schema.optionalKey(Schema.String),
      ticket: Schema.optionalKey(Schema.Struct({ issue: Schema.String })),
      replies: Schema.Record(
        Schema.String,
        Schema.Struct({ answer: Schema.NullOr(Schema.Number), replyId: Schema.String }),
      ),
    }),
  ),
  ticket: Schema.NullOr(
    Schema.Struct({
      ticketId: Schema.optionalKey(Schema.String),
      customerId: Schema.optionalKey(Schema.String),
      status: Schema.String,
    }),
  ),
});

/** The channel's object, as `GET /channels/:id` shows it. Starts the object if it is not running. */
export const inspect = (api: string, channelId: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client
      .get(`${base(api)}/channels/${channelId}`)
      .pipe(Effect.flatMap(HttpClientResponse.filterStatusOk), retryFresh);
    return yield* HttpClientResponse.schemaBodyJson(Inspection)(response);
  }).pipe(Effect.orDie);

/** Resets the channel's object, as an eviction does (`DISCORD_DEBUG_ROUTES=true` only). */
export const crash = (api: string, channelId: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    yield* client.post(`${base(api)}/channels/${channelId}/crash`);
  }).pipe(Effect.orDie);

/** Repeats `read` every 250 ms until `done` holds, at most `seconds`; dies with the last value otherwise. */
export const eventually = <A, E, R>(
  read: Effect.Effect<A, E, R>,
  done: (value: A) => boolean,
  seconds = 30,
) =>
  read.pipe(
    Effect.flatMap((value) => (done(value) ? Effect.succeed(value) : Effect.fail(value))),
    Effect.retry({ schedule: Schedule.spaced(Duration.millis(250)), times: seconds * 4 }),
    Effect.catch((last) =>
      Effect.die(new Error(`eventually: gave up; last value ${JSON.stringify(last)}`)),
    ),
  );
