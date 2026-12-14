/**
 * The bot's Worker. It hosts the `Gateway`, which receives Discord's messages over its WebSocket, and the `Channel`
 * objects that answer them. Its own routes only start and inspect the connection:
 *
 * - `POST /gateway/connect`: opens the Gateway's socket and keeps it open. Call it once after a deploy; repeating it
 *   is harmless.
 * - `GET /gateway`: whether the socket is open, and why it closed for good, if it did.
 * - With `DISCORD_DEBUG_ROUTES=true` only (the tests, a scratch stage), since a channel's ID is no secret but its
 *   transcript is:
 *   - `POST /gateway/dispatch` with a `GatewayEvent`: handles the event as if the socket delivered it.
 *   - `GET /channels/:id`: the object's transcript, tasks, documents and alarm.
 *   - `POST /channels/:id/crash`: resets the object, as an eviction does.
 */
import { compatibility } from "@effect-durable-harness/cloudflare";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { GatewayEvent, Snowflake } from "../protocol.ts";
import { Channel, ChannelLive } from "./Channel.ts";
import { Gateway, GatewayLive } from "./Gateway.ts";

const channelRoute = /^\/channels\/([^/]+)$/u;
const crashRoute = /^\/channels\/([^/]+)\/crash$/u;

const decodeChannelId = Schema.decodeUnknownOption(Snowflake);

/** The one Gateway connection a bot keeps. */
const GATEWAY = "discord";

export default class Api extends Cloudflare.Worker<Api>()(
  "Api",
  { main: import.meta.url, compatibility: compatibility() },
  Effect.gen(function* () {
    const channels = yield* Channel;
    const gateways = yield* Gateway;
    // Read at init, so Alchemy binds it. Off by default: a channel's ID is no secret, and its transcript is.
    const debugRoutes = yield* Config.Boolean("DISCORD_DEBUG_ROUTES").pipe(
      Config.withDefault(false),
      Effect.orDie,
    );
    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        const path = new URL(request.url, "http://api").pathname;
        const gateway = gateways.getByName(GATEWAY);
        if (path === "/gateway/connect" && request.method === "POST") {
          return yield* HttpServerResponse.json(yield* gateway.start());
        }
        if (path === "/gateway" && request.method === "GET") {
          return yield* HttpServerResponse.json(yield* gateway.status());
        }
        if (!debugRoutes) {
          return yield* HttpServerResponse.json({ error: "Not found" }, { status: 404 });
        }
        if (path === "/gateway/dispatch" && request.method === "POST") {
          const event = yield* request.json.pipe(
            Effect.flatMap(Schema.decodeUnknownEffect(GatewayEvent)),
            Effect.option,
          );
          if (Option.isNone(event)) {
            return yield* HttpServerResponse.json(
              { error: "Expected a GatewayEvent" },
              { status: 400 },
            );
          }
          return yield* HttpServerResponse.json(yield* gateway.dispatch(event.value));
        }
        const crash = crashRoute.exec(path);
        const crashed = decodeChannelId(decodeURIComponent(crash?.[1] ?? ""));
        if (crash !== null && Option.isSome(crashed) && request.method === "POST") {
          yield* channels
            .getByName(crashed.value)
            .crash()
            .pipe(Effect.catchCause(() => Effect.void));
          return HttpServerResponse.empty({ status: 204 });
        }
        const channel = channelRoute.exec(path);
        const channelId = decodeChannelId(decodeURIComponent(channel?.[1] ?? ""));
        if (channel !== null && Option.isSome(channelId) && request.method === "GET") {
          return yield* HttpServerResponse.json(
            yield* channels.getByName(channelId.value).inspect(),
          );
        }
        return yield* HttpServerResponse.json({ error: "Not found" }, { status: 404 });
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logError("api: request failed", cause).pipe(
            Effect.andThen(HttpServerResponse.json({ error: "Internal error" }, { status: 500 })),
          ),
        ),
      ),
    };
  }).pipe(
    // Effect spans in Workers Observability: the Worker's and the objects', the agent's phases included.
    // The Gateway hands messages to the channels: it gets the same `Channel` binding as the Worker.
    Effect.provide(
      Layer.mergeAll(GatewayLive.pipe(Layer.provideMerge(ChannelLive)), Cloudflare.Telemetry()),
    ),
  ),
) {}
