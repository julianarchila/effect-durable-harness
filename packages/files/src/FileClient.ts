/**
 * The browser's side of `FileHttp`: `upload` sends a file to the route an application serves `FileHttp.upload` on,
 * and answers the reference to name in a prompt.
 *
 * ```ts
 * const file = yield* FileClient.upload(`/api/sessions/${name}/files`, picked);
 * yield* session.submit(conversationId, "Summarize it", { files: [file] });
 * ```
 *
 * It imports nothing of the store or the server, so a browser's bundle holds only this.
 *
 * @since 0.5.0
 */
import { FileRef } from "@effect-durable-harness/core/Message";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

/**
 * An upload did not store the file. `status` is the response's, when there was one: 413 for a file larger than the
 * store takes, 400 for one that did not arrive whole.
 *
 * @category errors
 * @since 0.5.0
 */
export class UploadFailed extends Schema.TaggedError<UploadFailed>()("UploadFailed", {
  message: Schema.String,
  status: Schema.optionalKey(Schema.Number),
}) {}

/**
 * Options of `upload`.
 *
 * @category models
 * @since 0.5.0
 */
export interface UploadOptions {
  /** The file's name. Default the `File`'s own, or `file` for a `Blob` that has none. */
  readonly name?: string | undefined;
  /**
   * Makes a repeated upload answer the first one's file: one key per file the user picked, kept across retries.
   * Without it, each upload is a new file.
   */
  readonly idempotencyKey?: string | undefined;
  /** Headers for the application's own authorization. */
  readonly headers?: Readonly<Record<string, string>> | undefined;
  /** Default the global `fetch`. */
  readonly fetch?: ((url: string, init: RequestInit) => Promise<Response>) | undefined;
}

const decodeFile = Schema.decodeUnknownOption(Schema.fromJsonString(FileRef));
const decodeError = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ error: Schema.String })),
);

/**
 * Uploads `file` to `url`, the route of `FileHttp.upload`, and answers its reference. Interrupting it aborts the
 * request.
 *
 * @category constructors
 * @since 0.5.0
 */
export const upload = (
  url: string,
  file: Blob,
  options: UploadOptions = {},
): Effect.Effect<FileRef, UploadFailed> =>
  Effect.gen(function* () {
    const name = options.name ?? (file instanceof File ? file.name : "file");
    const target = `${url}${url.includes("?") ? "&" : "?"}name=${encodeURIComponent(name)}`;
    const send =
      options.fetch ?? ((input: string, init: RequestInit) => globalThis.fetch(input, init));
    const headers = new Headers(options.headers);
    if (file.type !== "") headers.set("content-type", file.type);
    if (options.idempotencyKey !== undefined)
      headers.set("idempotency-key", options.idempotencyKey);
    const response = yield* Effect.tryPromise({
      try: (signal) => send(target, { method: "PUT", body: file, headers, signal }),
      catch: (cause) => new UploadFailed({ message: `${name} was not sent: ${String(cause)}` }),
    });
    const body = yield* Effect.tryPromise({
      try: () => response.text(),
      catch: () =>
        new UploadFailed({
          message: `${name} was not stored (${response.status})`,
          status: response.status,
        }),
    });
    const stored = response.ok ? decodeFile(body) : Option.none();
    if (Option.isSome(stored)) return stored.value;
    return yield* new UploadFailed({
      message: Option.match(decodeError(body), {
        onNone: () => `${name} was not stored (${response.status})`,
        onSome: (failure) => failure.error,
      }),
      status: response.status,
    });
  }).pipe(Effect.withSpan("FileClient.upload"));
