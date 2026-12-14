/**
 * The bot's connection to Discord's Gateway: one Durable Object (`getByName("discord")`) that holds the WebSocket
 * Discord sends messages over, and hands each message the bot answers to its channel's `Channel` object.
 *
 * - `start` opens the socket (`IDENTIFY`, or `RESUME` with the stored session) and arms an alarm every 30 seconds.
 *   The alarm reopens a socket the object lost, by eviction or a dropped connection; `RESUME` replays what Discord
 *   sent meanwhile. Call it once after a deploy: `POST /gateway/connect`.
 * - The session ID, the resume URL and the last sequence number are stored, so a new instance resumes.
 * - `dispatch` takes one event, from the socket or, for the tests, from `POST /gateway/dispatch`. Discord delivers a
 *   replayed event again, and `Channel.receive` admits a message once, by its ID.
 *
 * The bot answers a message when it is a DM, when it mentions the bot, or when it is in a ticket's thread
 * (`Directory`). It ignores bots, itself included, and system messages.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import type { RuntimeContext } from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Clock from "effect/Clock";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import {
  type ChannelMessage,
  GatewayEvent,
  GatewayFrame,
  MessageCreate,
  type TicketRecord,
} from "../protocol.ts";
import { Channel } from "./Channel.ts";
import { Directory, DirectoryLive } from "./Directory.ts";

/** GUILDS, GUILD_MESSAGES, DIRECT_MESSAGES and MESSAGE_CONTENT (privileged: enable it in the Developer Portal). */
const INTENTS = (1 << 0) | (1 << 9) | (1 << 12) | (1 << 15);
const GATEWAY_URL = "wss://gateway.discord.gg";
const KEEP_ALIVE_MS = 30_000;
const RECONNECT_DELAY_MS = 2_000;
/** Close codes after which reconnecting cannot help: a bad token, or intents the app may not use. */
const FATAL_CLOSE_CODES: ReadonlySet<number> = new Set([4004, 4010, 4011, 4012, 4013, 4014]);

/** What the object keeps across instances. */
const Session = Schema.Struct({
  /** Set by `start`: the alarm keeps the socket only for a gateway someone connected. */
  enabled: Schema.Boolean,
  sessionId: Schema.NullOr(Schema.String),
  resumeUrl: Schema.NullOr(Schema.String),
  seq: Schema.NullOr(Schema.Int),
  /** Why the last socket closed for good, until the next `start`. */
  fatal: Schema.NullOr(Schema.String),
});
type Session = typeof Session.Type;
const EMPTY: Session = { enabled: false, sessionId: null, resumeUrl: null, seq: null, fatal: null };
const SESSION_KEY = "session";

const Hello = Schema.Struct({ heartbeat_interval: Schema.Number });
const Ready = Schema.Struct({ session_id: Schema.String, resume_gateway_url: Schema.String });
const decodeFrame = Schema.decodeUnknownOption(Schema.fromJsonString(GatewayFrame));
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

/** What `status` and `start` answer. */
export interface GatewayStatus {
  readonly enabled: boolean;
  readonly connected: boolean;
  readonly resumable: boolean;
  readonly fatal: string | null;
}

/** What `dispatch` did with an event. */
export type DispatchResult =
  | { readonly _tag: "Ignored"; readonly reason: string }
  | { readonly _tag: "Delivered"; readonly status: "accepted" | "duplicate" };

/** `Gateway`'s methods. */
export interface GatewayMethods {
  /**
   * Opens the socket unless it is open, and keeps it open; clears a fatal close. Not `connect`: a Durable Object
   * stub has a `connect` of its own, for TCP sockets, which the RPC method would not override.
   */
  readonly start: () => Effect.Effect<GatewayStatus>;
  /** The connection's state. */
  readonly status: () => Effect.Effect<GatewayStatus>;
  /** Handles one dispatched event as the socket delivers it. */
  readonly dispatch: (event: GatewayEvent) => Effect.Effect<DispatchResult>;
}

export class Gateway extends Cloudflare.DurableObject<Gateway, GatewayMethods>()("Gateway") {}

export const GatewayLive = Gateway.make(
  Effect.gen(function* () {
    // Isolate phase. Read at init, so Alchemy binds them to the Worker.
    const botToken = yield* Config.option(Config.Redacted("DISCORD_BOT_TOKEN")).pipe(Effect.orDie);
    // A bot's user ID is its application's ID.
    const botId = yield* Config.String("DISCORD_APPLICATION_ID").pipe(Effect.orDie);
    const gatewayUrl = yield* Config.String("DISCORD_GATEWAY_URL").pipe(
      Config.withDefault(GATEWAY_URL),
      Effect.orDie,
    );
    const channels = yield* Channel;
    const directory = yield* Directory;

    // @effect-diagnostics-next-line returnEffectInGen:off
    return Effect.gen(function* () {
      const state = yield* Cloudflare.DurableObjectState;
      // The socket's callbacks run outside any fiber: they fork with the instance's services.
      const services = yield* Effect.context<RuntimeContext>();
      const fork = <A, E>(effect: Effect.Effect<A, E, RuntimeContext>) =>
        Effect.runForkWith(services)(
          effect.pipe(
            Effect.catchCause((cause) => Effect.logError("gateway: handler failed", cause)),
          ),
        );

      let socket: WebSocket | undefined;
      let heartbeat: Fiber.Fiber<unknown> | undefined;
      let seq: number | null = null;

      const load = state.storage.get(SESSION_KEY).pipe(
        Effect.flatMap((stored) =>
          stored === undefined
            ? Effect.succeed(EMPTY)
            : Schema.decodeUnknownEffect(Session)(stored),
        ),
        Effect.orElseSucceed(() => EMPTY),
      );
      const update = (change: (session: Session) => Session) =>
        Effect.flatMap(load, (session) => state.storage.put(SESSION_KEY, change(session)));

      const status = Effect.map(
        load,
        (session): GatewayStatus => ({
          enabled: session.enabled,
          connected: socket !== undefined,
          resumable: session.sessionId !== null,
          fatal: session.fatal,
        }),
      );

      const send = (frame: { readonly op: number; readonly d: unknown }) => {
        socket?.send(encodeJson(frame));
      };

      const stopHeartbeat = () => {
        if (heartbeat !== undefined) Effect.runFork(Fiber.interrupt(heartbeat));
        heartbeat = undefined;
      };

      const open: Effect.Effect<void, never, RuntimeContext> = Effect.gen(function* () {
        if (socket !== undefined) return;
        if (Option.isNone(botToken)) {
          return yield* update((session) => ({
            ...session,
            fatal: "DISCORD_BOT_TOKEN is not set",
          }));
        }
        const session = yield* load;
        seq = session.seq;
        const base = session.resumeUrl ?? gatewayUrl;
        // Workers open an outgoing WebSocket with an upgrade request over https.
        const url = `${base.replace(/^wss:/u, "https:")}/?v=10&encoding=json`;
        const opened = yield* Effect.tryPromise(() =>
          fetch(url, { headers: { Upgrade: "websocket" } }),
        ).pipe(Effect.option);
        const ws = Option.getOrUndefined(opened)?.webSocket ?? undefined;
        if (ws === undefined) {
          yield* Effect.logWarning("gateway: could not open the socket; the alarm retries");
          return;
        }
        ws.accept();
        socket = ws;
        ws.addEventListener("message", (event) => {
          // Discord sends JSON text; anything else fails to decode and is dropped.
          const frame = decodeFrame(event.data);
          if (Option.isSome(frame)) fork(onFrame(ws, frame.value));
        });
        ws.addEventListener("close", (event) => fork(onClose(ws, event.code, event.reason)));
        ws.addEventListener("error", () => fork(onClose(ws, 1006, "socket error")));
      });

      const onFrame = (ws: WebSocket, frame: GatewayFrame) =>
        Effect.gen(function* () {
          if (frame.s !== undefined && frame.s !== null) seq = frame.s;
          switch (frame.op) {
            case 10: {
              const hello = Schema.decodeUnknownOption(Hello)(frame.d);
              const interval = Option.match(hello, {
                onNone: () => 41_250,
                onSome: (value) => value.heartbeat_interval,
              });
              stopHeartbeat();
              heartbeat = Effect.runFork(
                Effect.sync(() => send({ op: 1, d: seq })).pipe(
                  Effect.delay(interval),
                  Effect.repeat(Schedule.spaced(interval)),
                ),
              );
              const session = yield* load;
              const token = Option.match(botToken, { onNone: () => "", onSome: Redacted.value });
              if (session.sessionId !== null && session.seq !== null) {
                send({ op: 6, d: { token, session_id: session.sessionId, seq: session.seq } });
              } else {
                send({
                  op: 2,
                  d: {
                    token,
                    intents: INTENTS,
                    properties: {
                      os: "cloudflare",
                      browser: "effect-durable-harness",
                      device: "effect-durable-harness",
                    },
                  },
                });
              }
              return;
            }
            case 1:
              return send({ op: 1, d: seq });
            case 7:
              // Discord asks for a reconnect: close, and `onClose` resumes.
              return ws.close(4000, "reconnect requested");
            case 9: {
              // An invalid session: resumable only when Discord says so.
              if (frame.d !== true) {
                yield* update((session) => ({
                  ...session,
                  sessionId: null,
                  resumeUrl: null,
                  seq: null,
                }));
              }
              return ws.close(4000, "invalid session");
            }
            case 0: {
              const name = frame.t ?? "";
              if (name === "READY") {
                const ready = Schema.decodeUnknownOption(Ready)(frame.d);
                if (Option.isSome(ready)) {
                  yield* update((session) => ({
                    ...session,
                    sessionId: ready.value.session_id,
                    resumeUrl: ready.value.resume_gateway_url,
                  }));
                }
              }
              // The sequence number is what `RESUME` replays from.
              yield* update((session) => ({ ...session, seq }));
              if (name === "MESSAGE_CREATE") yield* dispatch({ t: name, d: frame.d });
              return;
            }
          }
        });

      const onClose = (ws: WebSocket, code: number, reason: string) =>
        Effect.gen(function* () {
          if (socket !== ws) return;
          socket = undefined;
          stopHeartbeat();
          if (FATAL_CLOSE_CODES.has(code)) {
            yield* Effect.logError(`gateway: closed for good (${code}: ${reason})`);
            return yield* update((session) => ({ ...session, fatal: `${code}: ${reason}` }));
          }
          yield* Effect.sleep(RECONNECT_DELAY_MS);
          const session = yield* load;
          if (session.enabled && session.fatal === null) yield* open;
        });

      const keepAlive = Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* state.storage.setAlarm(now + KEEP_ALIVE_MS);
      });

      const dispatch = (event: GatewayEvent) =>
        Effect.gen(function* () {
          if (event.t !== "MESSAGE_CREATE") {
            return { _tag: "Ignored", reason: event.t } satisfies DispatchResult;
          }
          const decoded = Schema.decodeUnknownOption(MessageCreate)(event.d);
          if (Option.isNone(decoded)) {
            return { _tag: "Ignored", reason: "unreadable message" } satisfies DispatchResult;
          }
          const message = decoded.value;
          if (message.author.bot === true || message.author.id === botId) {
            return { _tag: "Ignored", reason: "from a bot" } satisfies DispatchResult;
          }
          if (message.type !== 0 && message.type !== 19) {
            return { _tag: "Ignored", reason: "system message" } satisfies DispatchResult;
          }
          const dm = message.guild_id === undefined;
          const mentioned = message.mentions.some((user) => user.id === botId);
          const ticket = dm
            ? Option.none<TicketRecord>()
            : yield* directory.ticketOf(message.channel_id);
          if (!dm && !mentioned && Option.isNone(ticket)) {
            return { _tag: "Ignored", reason: "not for the bot" } satisfies DispatchResult;
          }
          const content = message.content
            .replaceAll(`<@${botId}>`, "")
            .replaceAll(`<@!${botId}>`, "")
            .trim()
            .slice(0, 4_000);
          if (content.length === 0) {
            return { _tag: "Ignored", reason: "no text" } satisfies DispatchResult;
          }
          const received: ChannelMessage = {
            messageId: message.id,
            channelId: message.channel_id,
            guildId: message.guild_id ?? null,
            author: message.author.global_name ?? message.author.username,
            content,
            ticket: Option.getOrNull(ticket),
          };
          const result = yield* Host.withRuntimeContext(
            channels.getByName(message.channel_id).receive(received),
          );
          return { _tag: "Delivered", status: result.status } satisfies DispatchResult;
        }).pipe(
          Effect.catchCause((cause) =>
            Effect.logError("gateway: dispatch failed", cause).pipe(
              Effect.as({ _tag: "Ignored", reason: "delivery failed" } satisfies DispatchResult),
            ),
          ),
        );

      const instance = {
        start: () =>
          Effect.gen(function* () {
            yield* update((session) => ({ ...session, enabled: true, fatal: null }));
            yield* open;
            yield* keepAlive;
            return yield* status;
          }).pipe(Effect.provideContext(services)),
        status: () => status.pipe(Effect.provideContext(services)),
        dispatch: (event: GatewayEvent) => dispatch(event).pipe(Effect.provideContext(services)),
        // Every 30 seconds while enabled: reopen a socket the object lost; `RESUME` replays what it missed.
        alarm: () =>
          Effect.gen(function* () {
            const session = yield* load;
            if (!session.enabled) return;
            if (session.fatal === null) yield* open;
            yield* keepAlive;
          }).pipe(Effect.orDie, Effect.provideContext(services)),
      };
      return instance;
    });
  }),
).pipe(Layer.provide(DirectoryLive));
