/**
 * The example's Worker: serves `ExampleApi`. Bridge requests reach it only from containers, through their object's
 * interception (host `harness.internal`), and go to that object.
 */
import { compatibility } from "@effect-durable-harness/cloudflare";
import * as Bridge from "@effect-durable-harness/sandbox/Bridge";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import * as Etag from "effect/http/Etag";
import * as HttpPlatform from "effect/http/HttpPlatform";
import * as HttpRouter from "effect/http/HttpRouter";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { ExampleApi } from "./protocol.ts";
import { SandboxSession, SandboxSessionLive } from "./SandboxSession.ts";

// Workers have no file system: the API never serves files, and advertises no compression.
const HttpPlatformStub = Layer.succeed(HttpPlatform.HttpPlatform, {
  platform: "web",
  compression: {
    algorithms: new Set<HttpPlatform.CompressionAlgorithm>(),
    compressResponse: (response) => Effect.succeed(response),
  },
  fileResponse: () => Effect.die("HttpPlatform.fileResponse not supported"),
  fileWebResponse: () => Effect.die("HttpPlatform.fileWebResponse not supported"),
});

export default class Api extends Cloudflare.Worker<Api>()(
  "Api",
  { main: import.meta.url, compatibility: compatibility() },
  Effect.gen(function* () {
    const sessions = yield* SandboxSession;

    const SessionsLive = HttpApiBuilder.group(ExampleApi, "sessions", (handlers) =>
      handlers
        .handle("submit", ({ params, payload }) =>
          sessions.getByName(params.name).submit(payload).pipe(Effect.orDie),
        )
        .handle("status", ({ params }) =>
          sessions.getByName(params.name).status().pipe(Effect.orDie),
        )
        .handle("crash", ({ params }) =>
          sessions
            .getByName(params.name)
            .crash()
            .pipe(Effect.catchCause(() => Effect.void)),
        ),
    );

    const BridgeLive = HttpApiBuilder.group(ExampleApi, "bridge", (handlers) =>
      handlers.handle("call", ({ params, headers, payload }) =>
        Effect.gen(function* () {
          const request = yield* HttpServerRequest;
          if (request.headers["host"] !== "harness.internal") {
            return yield* new Bridge.BridgeUnauthorized({ message: "Not from a container" });
          }
          return yield* sessions.get(sessions.idFromString(params.objectId)).bridge({
            taskId: params.taskId,
            key: params.key,
            authorization: headers.authorization,
            message: payload,
          });
        }),
      ),
    );

    return {
      fetch: HttpApiBuilder.layer(ExampleApi).pipe(
        Layer.provide([SessionsLive, BridgeLive]),
        Layer.provide([Etag.layer, HttpPlatformStub, Path.layer]),
        HttpRouter.toHttpEffect,
      ),
    };
  }).pipe(Effect.provide(SandboxSessionLive)),
) {}
