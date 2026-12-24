import { assert, describe, it } from "@effect/vitest";
import { FileId } from "@effect-durable-harness/core/Message";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as FileStore from "../src/FileStore.ts";
import * as FileStoreConformance from "../src/testing/FileStoreConformance.ts";

describe("FileStore in memory", () => {
  for (const conformanceCase of FileStoreConformance.cases) {
    it.effect(conformanceCase.name, () =>
      conformanceCase.run.pipe(
        Effect.provide(
          Layer.sync(FileStore.FileStore, () =>
            FileStore.make(FileStore.makeMemoryBackend(), conformanceCase.options),
          ),
        ),
      ),
    );
  }
});

/** A backend whose first `failures` writes fail as a platform that is unavailable does. */
const flaky = (failures: number): FileStore.FileStoreBackend => {
  const backend = FileStore.makeMemoryBackend();
  let left = failures;
  return {
    ...backend,
    write: (key, content, options) =>
      Effect.suspend(() =>
        left-- > 0
          ? Effect.fail(
              new FileStore.FileStoreError({
                reason: new FileStore.Unavailable({ message: "internal error" }),
              }),
            )
          : backend.write(key, content, options),
      ),
  };
};

describe("FileStore.make", () => {
  it.effect("asks the platform for no key but its own IDs", () =>
    Effect.gen(function* () {
      const keys: Array<string> = [];
      const backend = FileStore.makeMemoryBackend();
      const seen = <A>(key: string, answer: A): A => {
        keys.push(key);
        return answer;
      };
      const store = FileStore.make({
        ...backend,
        head: (key) => seen(key, backend.head(key)),
        read: (key, range) => seen(key, backend.read(key, range)),
        remove: (key) => seen(key, backend.remove(key)),
      });
      const file = yield* store.put({ name: "a.txt", content: new TextEncoder().encode("x") });
      for (const id of ["../file_1", "file_1/../x", "FILE_1", `file_${"a".repeat(65)}`]) {
        const foreign = FileId.make(id);
        assert.isTrue(Option.isNone(yield* store.get(foreign)));
        yield* Effect.flip(Stream.runDrain(store.read(foreign)));
        yield* store.remove(foreign);
      }
      assert.isTrue(Option.isSome(yield* store.get(file.id)));
      assert.deepStrictEqual(keys, [file.id]);
    }),
  );

  it.effect("stores nothing when the platform fails, and stores under the same key later", () =>
    Effect.gen(function* () {
      const store = FileStore.make(flaky(1));
      const bytes = new TextEncoder().encode("hello");
      const error = yield* Effect.flip(
        store.put({ name: "a.txt", content: bytes, idempotencyKey: "k" }),
      );
      assert.strictEqual(error.reason._tag, "Unavailable");
      const file = yield* store.put({ name: "a.txt", content: bytes, idempotencyKey: "k" });
      assert.deepStrictEqual(yield* store.get(file.id), Option.some(file));
    }),
  );

  it.effect("reads a file's type from a stream that comes a byte at a time", () =>
    Effect.gen(function* () {
      const store = FileStore.make(FileStore.makeMemoryBackend());
      const png = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 13, 1, 2, 3, 4, 5, 6];
      const file = yield* store.put({
        name: "photo",
        content: Stream.fromIterable(png.map((byte) => Uint8Array.of(byte))),
      });
      assert.strictEqual(file.mediaType, "image/png");
      assert.strictEqual(file.size, png.length);
      assert.deepStrictEqual([...(yield* Stream.mkUint8Array(store.read(file.id)))], png);
    }),
  );

  it.effect("refuses a file its sender declares larger than the limit before reading it", () =>
    Effect.gen(function* () {
      const store = FileStore.make(FileStore.makeMemoryBackend(), { maxBytes: 10 });
      const error = yield* Effect.flip(
        store.put({ name: "big.bin", content: Stream.die("read"), size: 11 }),
      );
      assert.strictEqual(error.reason._tag, "Rejected");
    }),
  );
});
