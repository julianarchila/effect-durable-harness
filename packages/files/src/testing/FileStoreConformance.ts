/**
 * What every `FileStore` does, as cases that need no test runner: a platform's store runs them against its own
 * backend, also where a runner cannot go, such as inside a Durable Object behind a route.
 *
 * @since 0.5.0
 */
import { FileId } from "@effect-durable-harness/core/Message";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as FileStore from "../FileStore.ts";

/**
 * An assertion of a conformance case did not hold. The message says what was expected and what the store returned.
 *
 * @category errors
 * @since 0.5.0
 */
export class ConformanceFailure extends Schema.TaggedError<ConformanceFailure>()(
  "ConformanceFailure",
  { message: Schema.String },
) {}

/**
 * One named conformance case, run against a fresh, empty store made with `options`. In vitest:
 * `it.effect(case.name, () => case.run.pipe(Effect.provide(storeLayer(case.options))))`.
 *
 * @category models
 * @since 0.5.0
 */
export interface ConformanceCase {
  readonly name: string;
  readonly options?: FileStore.MakeOptions | undefined;
  readonly run: Effect.Effect<
    void,
    ConformanceFailure | FileStore.FileStoreError,
    FileStore.FileStore
  >;
}

/** A value as text, bytes as their numbers, so two values are equal when their texts are. */
const show = <A>(value: A): string =>
  JSON.stringify(Predicate.isUint8Array(value) ? { bytes: [...value] } : value) ?? String(value);

const equal = <A>(actual: A, expected: A): Effect.Effect<void, ConformanceFailure> =>
  show(actual) === show(expected)
    ? Effect.void
    : Effect.fail(
        new ConformanceFailure({ message: `Expected ${show(expected)}, got ${show(actual)}` }),
      );

const differ = <A>(actual: A, other: A): Effect.Effect<void, ConformanceFailure> =>
  show(actual) === show(other)
    ? Effect.fail(new ConformanceFailure({ message: `Expected another value than ${show(other)}` }))
    : Effect.void;

const text = (value: string) => new TextEncoder().encode(value);
const PNG = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 13]);

/** `length` bytes of a file whose byte `n` is `n % 251`, from `offset`. */
const patterned = (offset: number, length: number) =>
  Uint8Array.from({ length }, (_, index) => (offset + index) % 251);

const bytesOf = (id: FileId, range?: FileStore.ByteRange) =>
  Effect.gen(function* () {
    const store = yield* FileStore.FileStore;
    return yield* Stream.mkUint8Array(store.read(id, range));
  });

/** The reason a store operation failed with, or a failure of the case when it succeeded. */
const reason = <A, R>(effect: Effect.Effect<A, FileStore.FileStoreError, R>) =>
  Effect.matchEffect(effect, {
    onSuccess: (value) =>
      Effect.fail(new ConformanceFailure({ message: `Expected a failure, got ${show(value)}` })),
    onFailure: (error) => Effect.succeed(error.reason._tag),
  });

/**
 * The cases, in an order that has no meaning: each needs a store of its own.
 *
 * @category testing
 * @since 0.5.0
 */
export const cases: ReadonlyArray<ConformanceCase> = [
  {
    name: "stores bytes and answers a reference that finds them",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const file = yield* store.put({ name: "notes.txt", content: text("hello world") });
      yield* equal(file.name, "notes.txt");
      yield* equal(file.mediaType, "text/plain");
      yield* equal(file.size, 11);
      yield* equal(yield* store.get(file.id), Option.some(file));
      yield* equal(yield* bytesOf(file.id), text("hello world"));
      yield* equal(yield* bytesOf(file.id, { offset: 6 }), text("world"));
      yield* equal(yield* bytesOf(file.id, { offset: 0, length: 5 }), text("hello"));
      yield* equal(yield* bytesOf(file.id, { offset: 3, length: 2 }), text("lo"));
    }),
  },
  {
    name: "stores a stream, with or without its length, and an empty file",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const chunks = () => Stream.make(text("one "), text("two "), text("three"));
      const sized = yield* store.put({ name: "a.txt", content: chunks(), size: 13 });
      const unsized = yield* store.put({ name: "b.txt", content: chunks() });
      yield* equal(sized.size, 13);
      yield* equal(unsized.size, 13);
      yield* differ(sized.id, unsized.id);
      yield* equal(yield* bytesOf(sized.id), text("one two three"));
      yield* equal(yield* bytesOf(unsized.id), text("one two three"));
      const empty = yield* store.put({ name: "empty.txt", content: new Uint8Array(0) });
      yield* equal(empty.size, 0);
      yield* equal(yield* bytesOf(empty.id), new Uint8Array(0));
    }),
  },
  {
    name: "reads the type from the bytes, and does not take a sender's word for one",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const typeOf = (file: FileStore.PutFile) =>
        Effect.map(store.put(file), (stored) => stored.mediaType);
      // The bytes win over what the sender said and over the extension.
      yield* equal(
        yield* typeOf({ name: "photo.txt", content: PNG, mediaType: "text/plain" }),
        "image/png",
      );
      // The first chunk may be shorter than the signature.
      yield* equal(
        yield* typeOf({
          name: "photo",
          content: Stream.make(PNG.subarray(0, 3), PNG.subarray(3)),
        }),
        "image/png",
      );
      // A type the store reads from bytes cannot be claimed for other bytes.
      yield* equal(
        yield* typeOf({ name: "fake.png", content: text("not a png"), mediaType: "image/png" }),
        "application/octet-stream",
      );
      yield* equal(
        yield* typeOf({ name: "fake.pdf", content: text("x"), mediaType: "application/pdf" }),
        "application/octet-stream",
      );
      yield* equal(
        yield* typeOf({ name: "doc", content: text("%PDF-1.7\n"), mediaType: "text/plain" }),
        "application/pdf",
      );
      // Other types are the sender's, without parameters; then the extension's.
      yield* equal(
        yield* typeOf({ name: "a", content: text("a,b"), mediaType: "Text/CSV; charset=utf-8" }),
        "text/csv",
      );
      yield* equal(
        yield* typeOf({ name: "Sales.XLSX", content: text("PK") }),
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
      );
      yield* equal(
        yield* typeOf({ name: "unknown.bin", content: text("?") }),
        "application/octet-stream",
      );
    }),
  },
  {
    name: "cuts a name to its last segment",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const nameOf = (name: string) =>
        Effect.map(store.put({ name, content: text("x") }), (file) => file.name);
      yield* equal(yield* nameOf("/tmp/out/report.csv"), "report.csv");
      yield* equal(yield* nameOf("C:\\Users\\me\\report.csv"), "report.csv");
      yield* equal(yield* nameOf("dir/"), "file");
    }),
  },
  {
    name: "answers the first file for a repeated idempotency key",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const first = yield* store.put({
        name: "first.txt",
        content: text("first"),
        idempotencyKey: "message-1",
      });
      const again = yield* store.put({
        name: "second.txt",
        content: text("second"),
        idempotencyKey: "message-1",
      });
      yield* equal(again, first);
      yield* equal(yield* bytesOf(first.id), text("first"));
      const other = yield* store.put({
        name: "first.txt",
        content: text("first"),
        idempotencyKey: "message-2",
      });
      yield* differ(other.id, first.id);
    }),
  },
  {
    name: "refuses a file over the store's limit, and stores it when it fits",
    options: { maxBytes: 8 },
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const put = (content: Uint8Array | Stream.Stream<Uint8Array>) =>
        store.put({ name: "big.txt", content, idempotencyKey: "upload-1" });
      yield* equal(yield* reason(put(text("123456789"))), "Rejected");
      yield* equal(
        yield* reason(put(Stream.make(text("1234"), text("5678"), text("9")))),
        "Rejected",
      );
      // Nothing was stored under the key: the next file is the key's first.
      const fits = yield* put(text("12345678"));
      yield* equal(fits.size, 8);
      yield* equal(yield* bytesOf(fits.id), text("12345678"));
    }),
  },
  {
    name: "stores nothing of a stream that fails",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const broken = Stream.concat(Stream.make(text("half")), Stream.fail("cut" as const));
      const failure = yield* store
        .put({ name: "a.txt", content: broken, idempotencyKey: "download-1" })
        .pipe(
          Effect.as("stored"),
          Effect.catch((error) => Effect.succeed(error)),
        );
      yield* equal<unknown>(failure, "cut");
      const whole = yield* store.put({
        name: "a.txt",
        content: text("whole"),
        idempotencyKey: "download-1",
      });
      yield* equal(yield* bytesOf(whole.id), text("whole"));
    }),
  },
  {
    name: "finds nothing for an unknown or a removed file",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const unknown = FileId.make("file_unknown");
      yield* equal(yield* store.get(unknown), Option.none());
      yield* equal(yield* reason(bytesOf(unknown)), "NotFound");
      yield* equal(yield* reason(bytesOf(unknown, { offset: 0, length: 0 })), "NotFound");
      yield* store.remove(unknown);
      // An ID the store did not give is no file, whatever it spells.
      for (const foreign of ["../other/file_unknown", "notes.txt", "f".repeat(2000)]) {
        const id = FileId.make(foreign);
        yield* equal(yield* store.get(id), Option.none());
        yield* equal(yield* reason(bytesOf(id)), "NotFound");
        yield* store.remove(id);
      }

      const file = yield* store.put({ name: "a.txt", content: text("x") });
      yield* store.remove(file.id);
      yield* store.remove(file.id);
      yield* equal(yield* store.get(file.id), Option.none());
      yield* equal(yield* reason(bytesOf(file.id)), "NotFound");
    }),
  },
  {
    name: "stores a stream longer than a platform takes in one piece, and reads any range of it",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      // 6.5 MiB in chunks that end on no boundary of a platform's parts; byte `n` is `n % 251`.
      const CHUNK = 700_001;
      const SIZE = 6.5 * 1024 * 1024;
      const content = Stream.map(Stream.range(0, Math.ceil(SIZE / CHUNK) - 1), (index) =>
        patterned(index * CHUNK, Math.min(CHUNK, SIZE - index * CHUNK)),
      );
      for (const file of [
        yield* store.put({ name: "long.bin", content }),
        yield* store.put({ name: "long.bin", content, size: SIZE }),
      ]) {
        yield* equal(file.size, SIZE);
        yield* equal(
          (yield* store.get(file.id)).pipe(Option.map((found) => found.size)),
          Option.some(SIZE),
        );
        for (const offset of [0, CHUNK - 3, 5 * 1024 * 1024 - 3, SIZE - 6]) {
          yield* equal(yield* bytesOf(file.id, { offset, length: 6 }), patterned(offset, 6));
        }
        yield* equal(yield* bytesOf(file.id, { offset: SIZE - 4 }), patterned(SIZE - 4, 4));
        let read = 0;
        yield* Stream.runForEach(store.read(file.id), (chunk) =>
          Effect.sync(() => {
            read += chunk.length;
          }),
        );
        yield* equal(read, SIZE);
      }
    }),
  },
  {
    name: "destroys every file, and stores again after it",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      yield* FileStore.destroy;
      const files = yield* Effect.forEach(["a", "b", "c"], (name) =>
        store.put({ name, content: text(name), idempotencyKey: name }),
      );
      yield* FileStore.destroy;
      for (const file of files) {
        yield* equal(yield* store.get(file.id), Option.none());
        yield* equal(yield* reason(bytesOf(file.id)), "NotFound");
      }
      const again = yield* store.put({ name: "a", content: text("again"), idempotencyKey: "a" });
      yield* equal(yield* bytesOf(again.id), text("again"));
    }),
  },
  {
    name: "resolves IDs to their references, in order, or to none when it lacks one",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const a = yield* store.put({ name: "a.txt", content: text("a") });
      const b = yield* store.put({ name: "b.txt", content: text("b") });
      yield* equal(yield* FileStore.resolve([b.id, a.id]), Option.some([b, a]));
      yield* equal(yield* FileStore.resolve([]), Option.some([]));
      yield* equal(yield* FileStore.resolve([a.id, FileId.make("file_unknown")]), Option.none());
    }),
  },
  {
    name: "keeps a name in any script, and cleans one of what is no text",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const named = (name: string) =>
        Effect.flatMap(store.put({ name, content: text("x") }), (file) =>
          // The name is read back from the platform, not from what `put` answered.
          Effect.map(store.get(file.id), (found) => Option.getOrUndefined(found)?.name),
        );
      yield* equal(yield* named("informe año (final) ñandú.csv"), "informe año (final) ñandú.csv");
      yield* equal(yield* named("報告書 📊 [1].pdf"), "報告書 📊 [1].pdf");
      yield* equal(yield* named("a\"b%c'd.txt"), "a\"b%c'd.txt");
      yield* equal(yield* named("line\nbreak\u202e.txt"), "line break .txt");
      const long = yield* named(`${"ñ".repeat(300)}.csv`);
      yield* equal(long?.endsWith(".csv"), true);
      yield* equal(new TextEncoder().encode(long ?? "").length <= 200, true);
    }),
  },
  {
    name: "reads what there is of a range that reaches past the end",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const file = yield* store.put({ name: "a.txt", content: text("0123456789") });
      yield* equal(yield* bytesOf(file.id, { offset: 8, length: 100 }), text("89"));
      yield* equal(yield* bytesOf(file.id, { offset: 0, length: 100 }), text("0123456789"));
      yield* equal(yield* bytesOf(file.id, { offset: 10 }), text(""));
      yield* equal(yield* bytesOf(file.id, { offset: 50, length: 5 }), text(""));
      yield* equal(yield* bytesOf(file.id, { offset: 3, length: 0 }), text(""));
    }),
  },
  {
    name: "refuses a stream that is not of the length it was declared to be, and stores nothing of it",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      const content = Stream.make(text("hello "), text("world"));
      for (const size of [5, 10, 12, 100]) {
        const key = `declared-${size}`;
        yield* equal(
          yield* reason(store.put({ name: "a.txt", content, size, idempotencyKey: key })),
          "Rejected",
        );
        // The key is free: nothing was stored under it.
        const stored = yield* store.put({ name: "a.txt", content, size: 11, idempotencyKey: key });
        yield* equal(yield* bytesOf(stored.id), text("hello world"));
      }
    }),
  },
  {
    name: "stores nothing of a put that is interrupted, with or without its length",
    run: Effect.gen(function* () {
      const store = yield* FileStore.FileStore;
      for (const size of [undefined, 100]) {
        const key = `interrupted-${size}`;
        const started = yield* Deferred.make<void>();
        // Its first bytes arrive, and no more ever do.
        const content = Stream.concat(
          Stream.fromEffect(Effect.as(Deferred.succeed(started, undefined), text("hello "))),
          Stream.never,
        );
        const fiber = yield* Effect.forkChild(
          store.put({ name: "a.txt", content, size, idempotencyKey: key }),
        );
        yield* Deferred.await(started);
        yield* Fiber.interrupt(fiber);
        // The key is free: nothing was stored under it.
        const stored = yield* store.put({
          name: "a.txt",
          content: text("whole"),
          idempotencyKey: key,
        });
        yield* equal(yield* bytesOf(stored.id), text("whole"));
      }
    }),
  },
];
