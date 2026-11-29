/**
 * The example's Worker.
 *
 * - `POST /session/:name/submit` with a text body submits it to the Session `:name`.
 * - `GET /session/:name` answers its status.
 * - `POST /session/:name/crash` resets its object.
 * - Requests to the bridge host (`harness.internal/s/:objectId/...`) come only from containers, through the
 *   object's interception: they go to that object's `bridge`.
 */
import { compatibility } from "@effect-durable-harness/cloudflare";
import { PATH_PREFIX } from "@effect-durable-harness/sandbox/Bridge";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { SandboxSession, SandboxSessionLive } from "./SandboxSession.ts";

const sessionRoute = /^\/session\/([a-zA-Z0-9_-]+)(?:\/(submit|crash))?$/u;
const bridgeRoute = /^\/s\/([0-9a-f]+)(\/.*)$/u;

export default class Api extends Cloudflare.Worker<Api>()(
  "Api",
  { main: import.meta.url, compatibility: compatibility() },
  Effect.gen(function* () {
    const sessions = yield* SandboxSession;
    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        const url = new URL(request.url, "http://worker");
        const bridge = bridgeRoute.exec(url.pathname);
        if (bridge !== null && request.headers["host"] === "harness.internal") {
          const [, objectId = "", path = ""] = bridge;
          if (!path.startsWith(PATH_PREFIX)) return HttpServerResponse.empty({ status: 404 });
          const body = yield* request.json.pipe(
            Effect.flatMap(Schema.decodeUnknownEffect(Schema.Json)),
            Effect.orElseSucceed(() => null),
          );
          const authorization = request.headers["authorization"] ?? "";
          const token = authorization.startsWith("Bearer ") ? authorization.slice(7) : null;
          const response = yield* sessions
            .get(sessions.idFromString(objectId))
            .bridge(path, token, body);
          return yield* HttpServerResponse.json(response.body, { status: response.status });
        }
        const route = sessionRoute.exec(url.pathname);
        if (route === null) return HttpServerResponse.empty({ status: 404 });
        const [, name = "", action] = route;
        const session = sessions.getByName(name);
        if (action === "submit") {
          const text = yield* request.text;
          return yield* HttpServerResponse.json(yield* session.submit(text));
        }
        if (action === "crash") {
          yield* session.crash().pipe(Effect.catchCause(() => Effect.void));
          return HttpServerResponse.empty({ status: 204 });
        }
        return yield* HttpServerResponse.json(yield* session.status());
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logError("api: request failed", cause).pipe(
            Effect.andThen(HttpServerResponse.json({ error: "Internal error" }, { status: 500 })),
          ),
        ),
      ),
    };
  }).pipe(Effect.provide(SandboxSessionLive)),
) {}
