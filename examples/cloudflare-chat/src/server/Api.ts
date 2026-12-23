/**
 * The API Worker: creates session IDs and routes each session's socket, files and invoices to its object, and the
 * containers' requests to the object that owns each. The web app's front door forwards `/api/*` here over a service
 * binding (`alchemy.run.ts`).
 */
import { compatibility } from "@effect-durable-harness/cloudflare";
import * as CloudflareSandbox from "@effect-durable-harness/sandbox-cloudflare/CloudflareSandbox";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { MAX_FILE_BYTES, fileName } from "../protocol.ts";
import { Session, SessionLive } from "./Session.ts";

const sessionRoute = /^\/api\/sessions\/([a-zA-Z0-9_-]+)\/?$/;
const filesRoute = /^\/api\/sessions\/([a-zA-Z0-9_-]+)\/files(?:\/([^/]+))?$/;
const invoicesRoute = /^\/api\/sessions\/([a-zA-Z0-9_-]+)\/invoices$/;
const crashRoute = /^\/api\/sessions\/([a-zA-Z0-9_-]+)\/crash$/;

const tooLarge = HttpServerResponse.jsonUnsafe(
  { error: `A file holds at most ${MAX_FILE_BYTES / 1024 / 1024} MB` },
  { status: 413 },
);

export default class Api extends Cloudflare.Worker<Api>()(
  "Api",
  { main: import.meta.url, compatibility: compatibility() },
  Effect.gen(function* () {
    const sessions = yield* Session;
    const bridge = yield* CloudflareSandbox.serve(sessions);

    /** Lists, uploads or downloads the files of a session's sandbox. */
    const files = Effect.fnUntraced(function* (
      request: HttpServerRequest,
      sessionId: string,
      encoded: string | undefined,
    ) {
      const session = sessions.getByName(sessionId);
      if (encoded === undefined) {
        return request.method === "GET"
          ? yield* HttpServerResponse.json(yield* session.files())
          : HttpServerResponse.empty({ status: 405 });
      }
      const name = fileName(
        yield* Effect.try(() => decodeURIComponent(encoded)).pipe(Effect.orElseSucceed(() => "")),
      );
      if (name === undefined) {
        return yield* HttpServerResponse.json({ error: "Not a file name" }, { status: 400 });
      }
      if (request.method === "PUT") {
        if (Number(request.headers["content-length"] ?? 0) > MAX_FILE_BYTES) return tooLarge;
        const content = new Uint8Array(yield* request.arrayBuffer);
        if (content.byteLength > MAX_FILE_BYTES) return tooLarge;
        yield* session.writeFile(name, content);
        return HttpServerResponse.empty({ status: 204 });
      }
      if (request.method !== "GET") return HttpServerResponse.empty({ status: 405 });
      const content = yield* session.readFile(name);
      if (content === null) {
        return yield* HttpServerResponse.json({ error: "No such file" }, { status: 404 });
      }
      return HttpServerResponse.uint8Array(content, {
        contentType: "application/octet-stream",
        headers: {
          "content-disposition": `attachment; filename*=UTF-8''${encodeURIComponent(name)}`,
          "x-content-type-options": "nosniff",
        },
      });
    });

    return {
      fetch: Effect.gen(function* () {
        const request = yield* HttpServerRequest;
        if (CloudflareSandbox.isBridgeRequest(request)) return yield* bridge;
        const path = request.url.split("?")[0] ?? "";
        if (path === "/api/sessions" || path === "/api/sessions/") {
          if (request.method !== "POST") return HttpServerResponse.empty({ status: 405 });
          const sessionId = `s${(yield* Random.nextIntBetween(0, 2 ** 31 - 1)).toString(36)}${(yield* Random.nextIntBetween(0, 2 ** 31 - 1)).toString(36)}`;
          return yield* HttpServerResponse.json(
            { sessionId, url: `/sessions/${sessionId}` },
            { status: 201 },
          );
        }
        const crash = crashRoute.exec(path);
        if (crash !== null && request.method === "POST") {
          yield* sessions
            .getByName(crash[1] ?? "")
            .crash()
            .pipe(Effect.catchCause(() => Effect.void));
          return HttpServerResponse.empty({ status: 204 });
        }
        const file = filesRoute.exec(path);
        if (file !== null) return yield* files(request, file[1] ?? "", file[2]);
        const invoices = invoicesRoute.exec(path);
        if (invoices !== null && request.method === "GET") {
          return yield* HttpServerResponse.json(
            yield* sessions.getByName(invoices[1] ?? "").invoices(),
          );
        }
        const session = sessionRoute.exec(path);
        if (session !== null && request.method === "DELETE") {
          yield* sessions
            .getByName(session[1] ?? "")
            .destroy()
            .pipe(Effect.orDie);
          return HttpServerResponse.empty({ status: 204 });
        }
        if (session !== null) {
          if (request.headers["upgrade"]?.toLowerCase() !== "websocket") {
            return yield* HttpServerResponse.json(
              { error: "WebSocket upgrade required" },
              { status: 426 },
            );
          }
          // No authentication: this is a sample.
          return yield* sessions.getByName(session[1] ?? "").fetch(request);
        }
        return yield* HttpServerResponse.json({ error: "Not found" }, { status: 404 });
      }).pipe(
        // The sandbox did not start or answer: the person can try again.
        Effect.catchTag("SandboxError", (error) =>
          HttpServerResponse.json({ error: error.message }, { status: 502 }),
        ),
      ),
    };
  }).pipe(
    // The Worker's Effect spans in Workers Observability, which samples and keeps them (`headSamplingRate`
    // lowers the share of invocations traced). The `Session` objects trace into the Agents dashboard instead.
    Effect.provide(Layer.mergeAll(SessionLive, Cloudflare.Telemetry())),
  ),
) {}
