import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Stream from "effect/Stream";
import * as FileClient from "../src/FileClient.ts";
import * as FileHttp from "../src/FileHttp.ts";
import * as FileStore from "../src/FileStore.ts";
import { png } from "./support.ts";

/** A `fetch` that an application's upload route answers, over `store`; `seen` holds the requests it got. */
const routeOver = (store: FileStore.FileStore["Service"]) => {
  const seen: Array<Request> = [];
  const fetch = (url: string, init: RequestInit) => {
    const request = new Request(url, init);
    seen.push(request);
    return Effect.runPromise(
      FileHttp.upload().pipe(
        Effect.provideService(
          HttpServerRequest.HttpServerRequest,
          HttpServerRequest.fromWeb(request),
        ),
        Effect.provideService(FileStore.FileStore, store),
        Effect.map((response) => HttpServerResponse.toWeb(response)),
      ),
    );
  };
  return { fetch, seen };
};

const URL_ = "http://app.test/api/sessions/s1/files";

describe("FileClient.upload", () => {
  it.effect("sends a file to the upload route and answers its reference", () =>
    Effect.gen(function* () {
      const store = FileStore.make(FileStore.makeMemoryBackend());
      const { fetch, seen } = routeOver(store);
      const picked = new File([png()], "foto año.png", { type: "application/octet-stream" });
      const file = yield* FileClient.upload(URL_, picked, {
        fetch,
        headers: { authorization: "Bearer t" },
      });
      assert.deepInclude(file, { name: "foto año.png", mediaType: "image/png", size: 29 });
      assert.strictEqual(seen[0]!.url, `${URL_}?name=foto%20a%C3%B1o.png`);
      assert.strictEqual(seen[0]!.headers.get("authorization"), "Bearer t");
      assert.deepStrictEqual(
        yield* Stream.mkUint8Array(store.read(file.id)),
        new Uint8Array(png()),
      );
    }),
  );

  it.effect("names a blob, and answers the first file for a repeated key", () =>
    Effect.gen(function* () {
      const { fetch } = routeOver(FileStore.make(FileStore.makeMemoryBackend()));
      const send = (text: string) =>
        FileClient.upload(`${URL_}?token=t`, new Blob([text], { type: "text/csv" }), {
          name: "data.csv",
          idempotencyKey: "pick-1",
          fetch,
        });
      const first = yield* send("a,b\n1,2\n");
      assert.deepInclude(first, { name: "data.csv", mediaType: "text/csv", size: 8 });
      assert.deepStrictEqual(yield* send("other"), first);
      const unnamed = yield* FileClient.upload(URL_, new Blob(["x"]), { fetch });
      assert.strictEqual(unnamed.name, "file");
    }),
  );

  it.effect("fails with the route's status and what it said", () =>
    Effect.gen(function* () {
      const { fetch } = routeOver(FileStore.make(FileStore.makeMemoryBackend(), { maxBytes: 4 }));
      const failure = yield* Effect.flip(
        FileClient.upload(URL_, new File(["0123456789"], "big.txt"), { fetch }),
      );
      assert.strictEqual(failure.status, 413);
      assert.match(failure.message, /larger than/u);
      const offline = yield* Effect.flip(
        FileClient.upload(URL_, new Blob(["x"]), {
          fetch: () => Promise.reject(new TypeError("Failed to fetch")),
        }),
      );
      assert.isUndefined(offline.status);
      assert.match(offline.message, /was not sent/u);
      const page = yield* Effect.flip(
        FileClient.upload(URL_, new Blob(["x"]), {
          fetch: () => Promise.resolve(new Response("<html>", { status: 502 })),
        }),
      );
      assert.strictEqual(page.status, 502);
    }),
  );
});
