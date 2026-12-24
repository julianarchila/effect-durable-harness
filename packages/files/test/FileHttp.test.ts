import { assert, describe, it } from "@effect/vitest";
import { FileId } from "@effect-durable-harness/core/Message";
import * as Effect from "effect/Effect";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as FileHttp from "../src/FileHttp.ts";
import * as FileStore from "../src/FileStore.ts";
import { png } from "./support.ts";

/** Serves one request with `handler`, as an application's route does, and answers the web response. */
const serve = (
  handler: Effect.Effect<
    HttpServerResponse.HttpServerResponse,
    never,
    HttpServerRequest.HttpServerRequest | FileStore.FileStore
  >,
  request: Request,
) =>
  handler.pipe(
    Effect.provideService(HttpServerRequest.HttpServerRequest, HttpServerRequest.fromWeb(request)),
    Effect.map((response) => HttpServerResponse.toWeb(response)),
  );

const put = (
  path: string,
  body: string | Uint8Array<ArrayBuffer>,
  headers: Record<string, string> = {},
) => new Request(`http://app.test${path}`, { method: "PUT", body, headers });

const get = (headers: Record<string, string> = {}) =>
  new Request("http://app.test/files/x", { headers });

/** A response's JSON body, as the fields a test reads of it. */
interface Answer {
  readonly id?: string;
  readonly name?: string;
  readonly mediaType?: string;
  readonly size?: number;
  readonly error?: string;
}
// SAFETY: a test's own view of a body it then asserts on.
const json = (response: Response) => Effect.promise(() => response.json() as Promise<Answer>);
const body = (response: Response) => Effect.promise(() => response.text());

const store =
  (options?: FileStore.MakeOptions) =>
  <A, E>(effect: Effect.Effect<A, E, FileStore.FileStore>): Effect.Effect<A, E> =>
    Effect.provideService(
      effect,
      FileStore.FileStore,
      FileStore.make(FileStore.makeMemoryBackend(), options),
    );

describe("FileHttp.upload", () => {
  it.effect("stores the body and answers the reference", () =>
    Effect.gen(function* () {
      const files = yield* FileStore.FileStore;
      const response = yield* serve(
        FileHttp.upload(),
        put("/files?name=n%C3%B3mina%202026.csv", "a,b\n1,2\n", { "content-type": "text/csv" }),
      );
      assert.strictEqual(response.status, 200);
      const answer = yield* json(response);
      const file = yield* files.get(FileId.make(answer.id ?? ""));
      assert.deepStrictEqual(Option.getOrUndefined(file), {
        id: FileId.make(answer.id ?? ""),
        name: "nómina 2026.csv",
        mediaType: "text/csv",
        size: 8,
      });
      assert.deepStrictEqual({ ...answer }, { ...Option.getOrUndefined(file) });
      assert.strictEqual(
        yield* files.read(FileId.make(answer.id ?? "")).pipe(Stream.decodeText(), Stream.mkString),
        "a,b\n1,2\n",
      );
    }).pipe(store()),
  );

  it.effect("reads the type from the bytes, whatever the request says", () =>
    Effect.gen(function* () {
      const response = yield* serve(
        FileHttp.upload({ name: "photo" }),
        put("/files?name=ignored.txt", png(), { "content-type": "text/html" }),
      );
      assert.deepInclude(yield* json(response), { name: "photo", mediaType: "image/png" });
    }).pipe(store()),
  );

  it.effect("answers the first file for a repeated idempotency key", () =>
    Effect.gen(function* () {
      const upload = (text: string) =>
        serve(FileHttp.upload(), put("/files?name=a.txt", text, { "idempotency-key": "k1" })).pipe(
          Effect.flatMap(json),
        );
      const first = yield* upload("first");
      assert.deepStrictEqual(yield* upload("second"), first);
      assert.deepInclude(first, { size: 5 });
    }).pipe(store()),
  );

  it.effect("answers 400 for a body that is not of the length its request declared", () =>
    Effect.gen(function* () {
      const request = HttpServerRequest.fromWeb(put("/files?name=cut.txt", "0123"));
      const response = yield* FileHttp.upload().pipe(
        Effect.provideService(
          HttpServerRequest.HttpServerRequest,
          request.modify({ headers: { ...request.headers, "content-length": "10" } }),
        ),
        Effect.map((answer) => HttpServerResponse.toWeb(answer)),
      );
      assert.strictEqual(response.status, 400);
      assert.match((yield* json(response)).error ?? "", /shorter than the 10 bytes/u);
    }).pipe(store()),
  );

  it.effect("answers 413 for a file over the store's limit", () =>
    Effect.gen(function* () {
      const response = yield* serve(FileHttp.upload(), put("/files?name=big.txt", "0123456789"));
      assert.strictEqual(response.status, 413);
      assert.match((yield* json(response)).error ?? "", /larger than/u);
    }).pipe(store({ maxBytes: 4 })),
  );
});

const stored = (name: string, content: Uint8Array) =>
  Effect.gen(function* () {
    const files = yield* FileStore.FileStore;
    return yield* files.put({ name, content });
  });

/** What a test reads of a ranged response. */
const part = async (response: Response) => [
  response.status,
  response.headers.get("content-range"),
  response.headers.get("content-length"),
  await response.text(),
];

describe("FileHttp.download", () => {
  it.effect("answers the bytes with the file's type, name and length", () =>
    Effect.gen(function* () {
      const file = yield* stored('año "1".txt', new TextEncoder().encode("hello world"));
      const response = yield* serve(FileHttp.download(file.id), get());
      assert.strictEqual(response.status, 200);
      assert.strictEqual(response.headers.get("content-type"), "text/plain");
      assert.strictEqual(response.headers.get("content-length"), "11");
      assert.strictEqual(response.headers.get("x-content-type-options"), "nosniff");
      assert.strictEqual(
        response.headers.get("content-disposition"),
        `attachment; filename="a_o _1_.txt"; filename*=UTF-8''a%C3%B1o%20%221%22.txt`,
      );
      assert.strictEqual(yield* body(response), "hello world");
    }).pipe(store()),
  );

  it.effect("shows an image in place, and downloads what could run as a page", () =>
    Effect.gen(function* () {
      const photo = yield* stored("photo.png", png());
      const page = yield* stored("page.html", new TextEncoder().encode("<script>1</script>"));
      const shown = yield* serve(FileHttp.download(photo.id), get());
      const saved = yield* serve(FileHttp.download(page.id), get());
      assert.match(shown.headers.get("content-disposition")!, /^inline;/u);
      assert.match(saved.headers.get("content-disposition")!, /^attachment;/u);
      assert.strictEqual(saved.headers.get("content-type"), "text/html");
    }).pipe(store()),
  );

  it.effect("answers a range of the bytes", () =>
    Effect.gen(function* () {
      const file = yield* stored("a.txt", new TextEncoder().encode("0123456789"));
      const ranged = (range: string) => serve(FileHttp.download(file.id), get({ range }));
      const read = (range: string) =>
        Effect.flatMap(ranged(range), (response) => Effect.promise(() => part(response)));
      assert.deepStrictEqual(yield* read("bytes=2-5"), [206, "bytes 2-5/10", "4", "2345"]);
      assert.deepStrictEqual(yield* read("bytes=7-"), [206, "bytes 7-9/10", "3", "789"]);
      assert.deepStrictEqual(yield* read("bytes=-3"), [206, "bytes 7-9/10", "3", "789"]);
      assert.deepStrictEqual(yield* read("bytes=8-99"), [206, "bytes 8-9/10", "2", "89"]);
      // Outside the file there is nothing to give; a header this does not read gets the whole file.
      assert.deepStrictEqual(yield* read("bytes=10-"), [416, "bytes */10", null, ""]);
      assert.deepStrictEqual(yield* read("bytes=0-1,4-5"), [200, null, "10", "0123456789"]);
      assert.deepStrictEqual(yield* read("lines=1-2"), [200, null, "10", "0123456789"]);
    }).pipe(store()),
  );

  it.effect("answers nothing more to a client that has the file", () =>
    Effect.gen(function* () {
      const files = yield* FileStore.FileStore;
      const file = yield* files.put({ name: "a.txt", content: new TextEncoder().encode("hello") });
      const first = yield* serve(FileHttp.download(file.id), get());
      const etag = first.headers.get("etag") ?? "";
      const again = yield* serve(FileHttp.download(file.id), get({ "if-none-match": etag }));
      assert.strictEqual(again.status, 304);
      assert.strictEqual(yield* body(again), "");
      // As a cache sends it back: weak, among others.
      const listed = get({ "if-none-match": `"other", W/${etag}` });
      assert.strictEqual((yield* serve(FileHttp.download(file.id), listed)).status, 304);
      const others = get({ "if-none-match": '"other"' });
      assert.strictEqual((yield* serve(FileHttp.download(file.id), others)).status, 200);
      assert.strictEqual(first.headers.get("content-security-policy"), "sandbox");
    }).pipe(store()),
  );

  it.effect("serves a file whose sender named it and typed it to break a header", () =>
    Effect.gen(function* () {
      const files = yield* FileStore.FileStore;
      const file = yield* files.put({
        name: 'a"\r\nx: y\uD800.txt',
        content: new TextEncoder().encode("hello"),
        mediaType: "text/x\r\nset-cookie: a=b",
      });
      const response = yield* serve(FileHttp.download(file.id), get());
      assert.strictEqual(response.status, 200);
      assert.strictEqual(response.headers.get("content-type"), "text/plain");
      assert.isNull(response.headers.get("set-cookie"));
      assert.isNull(response.headers.get("x"));
      assert.strictEqual(yield* body(response), "hello");
    }).pipe(store()),
  );

  it.effect("answers 503 without the platform's words when the store fails", () =>
    Effect.gen(function* () {
      const failing: FileStore.FileStoreBackend = {
        ...FileStore.makeMemoryBackend(),
        head: () =>
          Effect.fail(
            new FileStore.FileStoreError({
              reason: new FileStore.Unavailable({ message: "bucket acct-123/key secret detail" }),
            }),
          ),
      };
      const response = yield* serve(FileHttp.download("file_x"), get()).pipe(
        Effect.provideService(FileStore.FileStore, FileStore.make(failing)),
      );
      assert.strictEqual(response.status, 503);
      assert.notInclude(yield* body(response), "secret");
    }),
  );

  it.effect("answers 404 for a file the store lacks", () =>
    Effect.gen(function* () {
      const response = yield* serve(FileHttp.download("file_none"), get());
      assert.strictEqual(response.status, 404);
      assert.deepStrictEqual(yield* json(response), { error: "No such file" });
    }).pipe(store()),
  );
});
