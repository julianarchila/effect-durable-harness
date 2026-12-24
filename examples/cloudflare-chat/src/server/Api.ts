/**
 * The API Worker: creates session IDs, routes each session's socket and invoices to its object and the containers'
 * requests to the object that owns each, and serves each session's files from R2. The web app's front door forwards `/api/*` here over a service
 * binding (`alchemy.run.ts`).
 */
import { compatibility } from "@effect-durable-harness/cloudflare";
import * as CloudflareSandbox from "@effect-durable-harness/cloudflare/CloudflareSandbox";
import * as R2FileStore from "@effect-durable-harness/cloudflare/R2FileStore";
import * as FileHttp from "@effect-durable-harness/files/FileHttp";
import * as FileStore from "@effect-durable-harness/files/FileStore";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Random from "effect/Random";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { Session, SessionLive, Uploads, fileStoreOptions } from "./Session.ts";

const sessionRoute = /^\/api\/sessions\/([a-zA-Z0-9_-]+)\/?$/;
const filesRoute = /^\/api\/sessions\/([a-zA-Z0-9_-]+)\/files(?:\/([a-zA-Z0-9_-]+))?$/;
const invoicesRoute = /^\/api\/sessions\/([a-zA-Z0-9_-]+)\/invoices$/;
const crashRoute = /^\/api\/sessions\/([a-zA-Z0-9_-]+)\/crash$/;

export default class Api extends Cloudflare.Worker<Api>()(
  "Api",
  { main: import.meta.url, compatibility: compatibility() },
  Effect.gen(function* () {
    const sessions = yield* Session;
    const uploads = yield* Cloudflare.R2.ReadWriteBucket(Uploads);

    /**
     * Stores a file of a session (`PUT /files?name=`) or answers one (`GET /files/:id`), straight from R2: the
     * session's object is not woken. No authentication: this is a sample.
     */
    const files = (request: HttpServerRequest, sessionId: string, fileId: string | undefined) => {
      const store = R2FileStore.make(uploads, {
        ...fileStoreOptions,
        // The prefix the object's own store uses: its id.
        prefix: sessions.idFromName(sessionId).toString(),
      });
      const uploading = request.method === "PUT" || request.method === "POST";
      if (fileId === undefined ? !uploading : request.method !== "GET") {
        return Effect.succeed(HttpServerResponse.empty({ status: 405 }));
      }
      return Effect.provideService(
        fileId === undefined ? FileHttp.upload() : FileHttp.download(fileId),
        FileStore.FileStore,
        store,
      );
    };

    const app = Effect.gen(function* () {
      const request = yield* HttpServerRequest;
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
    });
    return { fetch: yield* CloudflareSandbox.route(sessions, app) };
  }).pipe(
    // The Worker's Effect spans in Workers Observability, which samples and keeps them (`headSamplingRate`
    // lowers the share of invocations traced). The `Session` objects trace into the Agents dashboard instead.
    Effect.provide(
      Layer.mergeAll(SessionLive, Cloudflare.Telemetry(), Cloudflare.R2.ReadWriteBucketBinding),
    ),
  ),
) {}
