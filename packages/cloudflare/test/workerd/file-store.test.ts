import * as FileStoreConformance from "@effect-durable-harness/files/testing/FileStoreConformance";
import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Test from "@alchemy.run/test/Vitest";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import { expect } from "vitest";
import Stack from "./alchemy.run.ts";

/**
 * The `FileStore` conformance suite on `R2FileStore`, inside an Alchemy Durable Object on local workerd. Each case
 * runs in a fresh object, so it starts from an empty prefix of the bucket. `ALCHEMY_TEST_DEV=0` runs the same file
 * against a deployed stage.
 */
const { test, beforeAll, afterAll, deploy, destroy } = Test.make({
  providers: Cloudflare.providers(),
  state: Alchemy.localState(),
  dev: true,
});

const stack = beforeAll(deploy(Stack), { timeout: 300_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 300_000 });

const post = (url: string, path: string, body?: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const request = HttpClientRequest.post(`${url.replace(/\/+$/, "")}${path}`);
    const response = yield* client
      .execute(body === undefined ? request : HttpClientRequest.bodyText(request, body))
      .pipe(
        Effect.flatMap(HttpClientResponse.filterStatusOk),
        // A fresh deployment can answer 404 / error 1042 for a few seconds.
        Effect.retry({ schedule: Schedule.spaced("1 second"), times: 30 }),
      );
    return yield* response.json;
  });

for (const [index, conformanceCase] of FileStoreConformance.cases.entries()) {
  test(
    conformanceCase.name,
    Effect.gen(function* () {
      const { url } = yield* stack;
      expect(yield* post(url, `/files/conformance-${process.pid}-${index}/${index}`)).toEqual({
        ok: true,
      });
    }),
  );
}

test(
  "a Worker stores under the object's id what the object's store then reads",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const path = `/files/upload-${process.pid}/upload`;
    const first = yield* post(url, path, "from the worker");
    expect(first).toMatchObject({
      file: { name: "upload.txt", mediaType: "text/plain", size: 15 },
      text: "from the worker",
    });
    // The same key from the Worker finds the first file.
    expect(yield* post(url, path, "again")).toEqual(first);
  }),
);
