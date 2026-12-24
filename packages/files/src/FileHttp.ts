/**
 * A Session's files over HTTP: `upload` stores a request's body and `download` answers a file's bytes. Both are
 * handlers over the request and the `FileStore`. An application mounts them on its own routes, behind its own
 * authorization, and provides the store of the Session the request is for:
 *
 * ```ts
 * // PUT /sessions/:name/files?name=report.pdf
 * FileHttp.upload().pipe(Effect.provideService(FileStore.FileStore, storeOf(name)));
 * // GET /sessions/:name/files/:id
 * FileHttp.download(id).pipe(Effect.provideService(FileStore.FileStore, storeOf(name)));
 * ```
 *
 * Neither answers with a failure: what goes wrong is a response with its status.
 *
 * @since 0.5.0
 */
import { FileId, type FileRef } from "@effect-durable-harness/core/Message";
import * as Effect from "effect/Effect";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { FileStore, type FileStoreError } from "./FileStore.ts";

/**
 * Options of `upload`.
 *
 * @category models
 * @since 0.5.0
 */
export interface UploadOptions {
  /** The file's name. Default the request's `name` query parameter, or `file`. */
  readonly name?: string | undefined;
  /**
   * The key that makes a repeated upload answer the first one's file. Default the request's `Idempotency-Key`
   * header; without one, each upload is a new file.
   */
  readonly idempotencyKey?: string | undefined;
}

const decodeFileId = Schema.decodeUnknownOption(FileId);

const error = (status: number, message: string): HttpServerResponse.HttpServerResponse =>
  HttpServerResponse.jsonUnsafe({ error: message }, { status });

/** The status of a store's failure: a file too large is 413, and one not of its declared length a bad request. */
const statusOf = (reason: FileStoreError["reason"]): number => {
  switch (reason._tag) {
    case "NotFound":
      return 404;
    case "Rejected":
      return reason.kind === "tooLarge" ? 413 : 400;
    case "Unavailable":
      return 503;
  }
};

/** The answer to a store's failure. A platform's own words stay in the log: they are not the client's to read. */
const storeFailed = (failure: FileStoreError) =>
  failure.reason._tag === "Unavailable"
    ? Effect.as(
        Effect.logWarning("The file store failed", failure),
        error(statusOf(failure.reason), "The file store is unavailable; try again"),
      )
    : Effect.succeed(error(statusOf(failure.reason), failure.message));

const query = (url: string, name: string): string | undefined =>
  URL.canParse(url, "http://localhost")
    ? (new URL(url, "http://localhost").searchParams.get(name) ?? undefined)
    : undefined;

/**
 * Stores the request's body as a file and answers its `FileRef` as JSON. The body is stored as it arrives; the
 * file's type is read from its bytes, and the request's `Content-Type` counts only where they do not say.
 *
 * It answers 413 for a file larger than the store takes, 400 for a body that is not of its `Content-Length` or
 * cannot be read, and 503 when the store fails.
 *
 * @category handlers
 * @since 0.5.0
 */
export const upload = (
  options: UploadOptions = {},
): Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest | FileStore> =>
  Effect.gen(function* () {
    const request = yield* HttpServerRequest;
    const store = yield* FileStore;
    // An empty header declares nothing: `Number("")` is 0.
    const length = Number(request.headers["content-length"] || undefined);
    const file = yield* store.put({
      name: options.name ?? query(request.url, "name") ?? "file",
      content: request.stream,
      mediaType: request.headers["content-type"],
      size: Number.isSafeInteger(length) && length >= 0 ? length : undefined,
      idempotencyKey: options.idempotencyKey ?? request.headers["idempotency-key"],
    });
    return HttpServerResponse.jsonUnsafe(file);
  }).pipe(
    Effect.catchTag("FileStoreError", storeFailed),
    // What is left is the request's own failure: its body did not arrive whole.
    Effect.catch(() => Effect.succeed(error(400, "The request's body could not be read"))),
    Effect.withSpan("FileHttp.upload"),
  );

/** The types a browser may show in place: it runs nothing of them. Any other is a download. */
const INLINE: ReadonlySet<string> = new Set([
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
  "application/pdf",
]);

const disposition = (file: FileRef): string => {
  const fallback = file.name.replace(/[^\x20-\x7e]|["\\]/gu, "_");
  const encoded = encodeURIComponent(file.name).replace(
    /['()*]/gu,
    (char) => `%${char.charCodeAt(0).toString(16).toUpperCase()}`,
  );
  return `${INLINE.has(file.mediaType) ? "inline" : "attachment"}; filename="${fallback}"; filename*=UTF-8''${encoded}`;
};

/** Whether an `If-None-Match` header names `etag`: alone, in a list, as a weak tag, or as `*`. */
const namesTag = (header: string | undefined, etag: string): boolean =>
  (header ?? "")
    .split(",")
    .map((tag) => tag.trim().replace(/^W\//u, ""))
    .some((tag) => tag === etag || tag === "*");

/**
 * What a `Range` header asks of a file of `size` bytes: one range, none it can give, or the whole file (for no
 * header, or one this does not read, such as several ranges).
 */
const rangeOf = (
  header: string | undefined,
  size: number,
): { readonly offset: number; readonly length: number } | "whole" | "none" => {
  const match = /^bytes=(\d*)-(\d*)$/iu.exec(header?.trim() ?? "");
  if (match === null) return "whole";
  const [, first = "", last = ""] = match;
  if (first === "") {
    // The last `last` bytes.
    if (last === "") return "whole";
    const length = Math.min(Number(last), size);
    return length === 0 ? "none" : { offset: size - length, length };
  }
  const offset = Number(first);
  if (offset >= size) return "none";
  const end = last === "" ? size - 1 : Math.min(Number(last), size - 1);
  return end < offset ? "whole" : { offset, length: end - offset + 1 };
};

/**
 * Answers the file `id`: its bytes as they are read, with its type, its name and its length. A `Range` header gets
 * its part of them (206), and an `If-None-Match` that names the file nothing more (304): a file never changes. The
 * response tells the browser not to guess another type, to download anything but an image or a PDF, and to run
 * nothing of what it shows, so a file a user sent cannot act as a page of the application.
 *
 * It answers 404 for a file the store lacks, 416 for a range outside it, and 503 when the store fails.
 *
 * @category handlers
 * @since 0.5.0
 */
export const download = (
  id: string,
): Effect.Effect<HttpServerResponse.HttpServerResponse, never, HttpServerRequest | FileStore> =>
  Effect.gen(function* () {
    const request = yield* HttpServerRequest;
    const store = yield* FileStore;
    const found = yield* Option.match(decodeFileId(id), {
      onNone: () => Effect.succeed(Option.none<FileRef>()),
      onSome: store.get,
    });
    if (Option.isNone(found)) return error(404, "No such file");
    const file = found.value;
    const etag = `"${file.id}"`;
    const headers = {
      "content-disposition": disposition(file),
      "x-content-type-options": "nosniff",
      "content-security-policy": "sandbox",
      "accept-ranges": "bytes",
      // A file never changes, and the next request for it is authorized again.
      "cache-control": "private, no-cache",
      etag,
    };
    if (namesTag(request.headers["if-none-match"], etag)) {
      return HttpServerResponse.empty({ status: 304, headers });
    }
    const range = rangeOf(request.headers["range"], file.size);
    if (range === "none") {
      return HttpServerResponse.empty({
        status: 416,
        headers: { ...headers, "content-range": `bytes */${file.size}` },
      });
    }
    if (range === "whole") {
      return HttpServerResponse.stream(store.read(file.id), {
        headers,
        contentType: file.mediaType,
        contentLength: file.size,
      });
    }
    return HttpServerResponse.stream(store.read(file.id, range), {
      status: 206,
      headers: {
        ...headers,
        "content-range": `bytes ${range.offset}-${range.offset + range.length - 1}/${file.size}`,
      },
      contentType: file.mediaType,
      contentLength: range.length,
    });
  }).pipe(Effect.catchTag("FileStoreError", storeFailed), Effect.withSpan("FileHttp.download"));
