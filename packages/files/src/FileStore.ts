/**
 * Where a Session's files live: `FileStore` keeps a file's bytes and answers its reference (`FileRef`), which is what
 * a transcript, a tool's arguments and a client hold. A file never changes once stored, and a store holds the files of
 * one Session: an ID from another Session finds nothing.
 *
 * A tool of yours stores what it made with `put` and reads what it was given with `get` and `read`. A platform
 * implements `FileStoreBackend`, bytes with a name and a type under a key, and `make` adds the rest: `layerMemory`
 * here, `R2FileStore` in `@effect-durable-harness/cloudflare`.
 *
 * @since 0.5.0
 */
import { FileId, FileRef } from "@effect-durable-harness/core/Message";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Random from "effect/Random";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import { fileName } from "./internal/name.ts";
import { HEAD_BYTES, mediaTypeOf } from "./internal/sniff.ts";

// -----------------------------------------------------------------------------
// errors
// -----------------------------------------------------------------------------

/**
 * The store has no such file: it was never stored here, or it was removed.
 *
 * @category errors
 * @since 0.5.0
 */
export class NotFound extends Schema.TaggedError<NotFound>()("NotFound", {
  message: Schema.String,
}) {}

/**
 * The store does not take the file: it is larger than the store allows, or not of the length its sender declared.
 *
 * @category errors
 * @since 0.5.0
 */
export class Rejected extends Schema.TaggedError<Rejected>()("Rejected", {
  /** `tooLarge`: over what the store takes. `lengthMismatch`: not of the length its sender declared. */
  kind: Schema.Literals(["tooLarge", "lengthMismatch"]),
  message: Schema.String,
}) {}

/**
 * The platform behind the store failed; a later try may work.
 *
 * @category errors
 * @since 0.5.0
 */
export class Unavailable extends Schema.TaggedError<Unavailable>()("Unavailable", {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

/**
 * A store operation failed. Handle one reason with `Effect.catchReason`.
 *
 * @category errors
 * @since 0.5.0
 */
export class FileStoreError extends Schema.TaggedError<FileStoreError>()("FileStoreError", {
  reason: Schema.Union([NotFound, Rejected, Unavailable]),
}) {
  override readonly cause = this.reason;

  override get message(): string {
    return this.reason.message;
  }
}

// -----------------------------------------------------------------------------
// service
// -----------------------------------------------------------------------------

/**
 * A file to store.
 *
 * @category models
 * @since 0.5.0
 */
export interface PutFile<E = never, R = never> {
  /**
   * As its sender calls it. The store keeps the last segment of a path, without characters that draw nothing, cut
   * to 200 bytes: a name goes into a prompt, a header and a path.
   */
  readonly name: string;
  readonly content: Uint8Array | Stream.Stream<Uint8Array, E, R>;
  /**
   * What the sender says it is. The bytes decide for PNG, JPEG, GIF, WebP and PDF, which a model is sent as they
   * are: a file named one of them whose bytes are not is stored as `application/octet-stream`. Text that is no
   * media type is not kept.
   */
  readonly mediaType?: string | undefined;
  /**
   * The length of a stream, when known: a platform may need it to store the stream without buffering it. A stream
   * of another length is `Rejected`.
   */
  readonly size?: number | undefined;
  /**
   * The same key answers the same file: a rerun, or a webhook delivered twice, stores nothing new. Use an identity
   * the caller already has, such as a message's ID or `call.key("download")`. A key names one file: two `put`s of
   * different bytes under one key at once leave one of them, and each may be answered its own reference.
   */
  readonly idempotencyKey?: string | undefined;
}

/**
 * A part of a file's bytes: from `offset`, `length` of them or the rest.
 *
 * @category models
 * @since 0.5.0
 */
export interface ByteRange {
  readonly offset: number;
  readonly length?: number | undefined;
}

/**
 * The files of one Session.
 *
 * @category services
 * @since 0.5.0
 */
export class FileStore extends Context.Service<
  FileStore,
  {
    /**
     * Stores the bytes and answers their reference. A file is there only once all of it is stored: a `put` that
     * fails, or is interrupted before its last byte is sent, leaves nothing. The same `idempotencyKey` answers the file stored under it.
     */
    readonly put: <E = never, R = never>(
      file: PutFile<E, R>,
    ) => Effect.Effect<FileRef, FileStoreError | E, R>;
    /** The reference, if the store has the file. */
    readonly get: (id: FileId) => Effect.Effect<Option.Option<FileRef>, FileStoreError>;
    /**
     * The bytes, or a range of them: what of the range the file has, so nothing for one that starts at its end or
     * past it. Fails `NotFound` for a file the store lacks.
     */
    readonly read: (id: FileId, range?: ByteRange) => Stream.Stream<Uint8Array, FileStoreError>;
    /** Removes the file. A no-op for one that is gone; a reference to it then finds nothing. */
    readonly remove: (id: FileId) => Effect.Effect<void, FileStoreError>;
    /** Removes every file of the Session, for a host that deletes it. The store stays usable, and empty. */
    readonly destroy: Effect.Effect<void, FileStoreError>;
  }
>()("@effect-durable-harness/files/FileStore") {}

// -----------------------------------------------------------------------------
// backend
// -----------------------------------------------------------------------------

/**
 * What a store keeps of a file beside its bytes.
 *
 * @stability unstable
 * @category models
 * @since 0.5.0
 */
export interface FileMetadata {
  readonly name: string;
  readonly mediaType: string;
}

/**
 * What a platform implements: a file's bytes and its metadata under a key, stored as one thing. Keys are the
 * store's own; a platform that serves several Sessions from one bucket adds the Session's identity.
 *
 * @stability unstable
 * @category models
 * @since 0.5.0
 */
export interface FileStoreBackend {
  /**
   * Stores the stream and `metadata` under `key`, replacing what was there: a reader finds all of it or none.
   * `size` is the stream's length when the caller knows it. The stream is run once; one that fails, and a write
   * that is interrupted before its last byte is sent, store nothing.
   */
  readonly write: <E, R>(
    key: string,
    content: Stream.Stream<Uint8Array, E, R>,
    options: { readonly size: number | undefined; readonly metadata: FileMetadata },
  ) => Effect.Effect<void, FileStoreError | E, R>;
  /** The length and the metadata of what is under `key`, if there is anything. */
  readonly head: (
    key: string,
  ) => Effect.Effect<Option.Option<FileMetadata & { readonly size: number }>, FileStoreError>;
  /**
   * The bytes under `key`, or what of a range of them there is: nothing for a range that starts at the end or past
   * it. Fails `NotFound` when there is nothing under `key`.
   */
  readonly read: (key: string, range?: ByteRange) => Stream.Stream<Uint8Array, FileStoreError>;
  /** Removes what is under `key`. A no-op when there is nothing. */
  readonly remove: (key: string) => Effect.Effect<void, FileStoreError>;
  /** Removes what is under every key of this store, and nothing of another's. */
  readonly removeAll: Effect.Effect<void, FileStoreError>;
}

/**
 * Options of `make`.
 *
 * @category models
 * @since 0.5.0
 */
export interface MakeOptions {
  /** The largest file the store takes; `put` fails `Rejected` beyond it. Default 100 MiB. */
  readonly maxBytes?: number | undefined;
}

const DEFAULT_MAX_BYTES = 100 * 1024 * 1024;

const encoder = new TextEncoder();

const rejected = (kind: Rejected["kind"], message: string) =>
  new FileStoreError({ reason: new Rejected({ kind, message }) });

const notFound = (id: string) =>
  new FileStoreError({ reason: new NotFound({ message: `No file ${id}` }) });

/**
 * The IDs `make` gives. Any other is no file of the store, and never reaches the backend as a key: an ID comes from
 * a URL or from a model.
 */
const STORE_ID = /^file_[0-9a-z]{1,64}$/u;

/** A count of bytes a range may hold: a whole number, from 0. */
const count = (value: number) => (Number.isFinite(value) ? Math.max(0, Math.trunc(value)) : 0);

/** A fresh ID. It is not a secret: the store's own scope is what keeps a Session's files from another. */
const randomId = Effect.map(
  Effect.all([Random.nextInt, Random.nextInt, Random.nextInt, Random.nextInt]),
  (parts) => FileId.make(`file_${parts.map((part) => (part >>> 0).toString(36)).join("")}`),
);

/** The ID a key always gets, so a repeated `put` finds the first one's file without an index of keys. */
const keyedId = (key: string) =>
  Effect.map(
    Effect.promise(() => crypto.subtle.digest("SHA-256", encoder.encode(key))),
    (digest) => FileId.make(`file_${Hex.encode(new Uint8Array(digest)).slice(0, 32)}`),
  );

/**
 * A stream's leading chunks, enough of them to tell the file's type, and the stream whole again: the type is
 * stored with the bytes, so it is read before the first of them is written.
 */
const peelHead = <E, R>(content: Stream.Stream<Uint8Array, E, R>) =>
  Effect.suspend(() => {
    let taken = 0;
    return Stream.peel(
      content,
      Sink.takeUntil((chunk: Uint8Array) => (taken += chunk.length) >= HEAD_BYTES),
    );
  }).pipe(
    Effect.map(([chunks, rest]) => ({
      head: concat(chunks).subarray(0, HEAD_BYTES),
      whole: Stream.concat(Stream.fromIterable(chunks), rest),
    })),
  );

const concat = (chunks: ReadonlyArray<Uint8Array>): Uint8Array => {
  const bytes = new Uint8Array(chunks.reduce((length, chunk) => length + chunk.length, 0));
  let at = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, at);
    at += chunk.length;
  }
  return bytes;
};

/**
 * A store over a platform's files. It names the files, makes a repeated `put` find the first, reads a file's type
 * from its bytes, cleans its name and refuses a file over `maxBytes`.
 *
 * @stability unstable
 * @category constructors
 * @since 0.5.0
 */
export const make = (
  backend: FileStoreBackend,
  options: MakeOptions = {},
): FileStore["Service"] => {
  const maxBytes = options.maxBytes ?? DEFAULT_MAX_BYTES;

  const get = Effect.fn("FileStore.get")(function* (id: FileId) {
    if (!STORE_ID.test(id)) return Option.none<FileRef>();
    const stored = yield* backend.head(id);
    return Option.map(
      stored,
      ({ name, mediaType, size }): FileRef => ({ id, name, mediaType, size }),
    );
  });

  /**
   * `content` as the store takes it: it fails when it grows past the store's limit, or is not of the length its
   * sender declared. `size` is its length so far.
   */
  const measured = <E, R>(
    name: string,
    content: Stream.Stream<Uint8Array, E, R>,
    declared: number | undefined,
  ) => {
    let size = 0;
    const limit = declared ?? maxBytes;
    const over =
      declared === undefined
        ? rejected("tooLarge", `${name} is larger than the ${maxBytes} bytes this store takes`)
        : rejected(
            "lengthMismatch",
            `${name} is longer than the ${declared} bytes it was declared to be`,
          );
    const stream: Stream.Stream<Uint8Array, FileStoreError | E, R> = Stream.concat(
      Stream.mapEffect(content, (chunk) => {
        size += chunk.length;
        return size > limit ? Effect.fail(over) : Effect.succeed(chunk);
      }),
      Stream.suspend(() =>
        declared === undefined || size === declared
          ? Stream.empty
          : Stream.fail(
              rejected(
                "lengthMismatch",
                `${name} is shorter than the ${declared} bytes it was declared to be`,
              ),
            ),
      ),
    );
    return { stream, size: () => size };
  };

  const put = <E, R>(file: PutFile<E, R>): Effect.Effect<FileRef, FileStoreError | E, R> =>
    Effect.gen(function* () {
      const id =
        file.idempotencyKey === undefined ? yield* randomId : yield* keyedId(file.idempotencyKey);
      if (file.idempotencyKey !== undefined) {
        const existing = yield* get(id);
        if (Option.isSome(existing)) return existing.value;
      }
      const name = fileName(file.name);
      const declared = Predicate.isUint8Array(file.content) ? file.content.length : file.size;
      if (declared !== undefined && declared > maxBytes) {
        return yield* rejected(
          "tooLarge",
          `${name} is larger than the ${maxBytes} bytes this store takes`,
        );
      }
      const { head, whole } = yield* peelHead(
        Predicate.isUint8Array(file.content) ? Stream.succeed(file.content) : file.content,
      );
      const mediaType = mediaTypeOf(head, name, file.mediaType);
      const content = measured(name, whole, declared);
      yield* backend.write(id, content.stream, {
        size: declared,
        metadata: { name, mediaType },
      });
      return { id, name, mediaType, size: content.size() } satisfies FileRef;
    }).pipe(Effect.scoped, Effect.withSpan("FileStore.put"));

  return FileStore.of({
    put,
    get,
    read: (id, range) => {
      if (!STORE_ID.test(id)) return Stream.fail(notFound(id));
      if (range === undefined) return backend.read(id);
      const offset = count(range.offset);
      if (range.length === undefined) return backend.read(id, { offset });
      const length = count(range.length);
      // A platform reads no range of no bytes; whether the file is there is still the answer.
      return length === 0
        ? Stream.unwrap(
            Effect.map(get(id), (file) =>
              Option.isSome(file) ? Stream.empty : Stream.fail(notFound(id)),
            ),
          )
        : backend.read(id, { offset, length });
    },
    remove: (id) =>
      STORE_ID.test(id) ? Effect.withSpan(backend.remove(id), "FileStore.remove") : Effect.void,
    destroy: Effect.withSpan(backend.removeAll, "FileStore.destroy"),
  });
};

// -----------------------------------------------------------------------------
// memory
// -----------------------------------------------------------------------------

/**
 * A backend in memory, for tests and for a process that keeps nothing.
 *
 * @stability unstable
 * @category constructors
 * @since 0.5.0
 */
export const makeMemoryBackend = (): FileStoreBackend => {
  const stored = new Map<string, { readonly bytes: Uint8Array; readonly metadata: FileMetadata }>();
  return {
    write: (key, content, { metadata }) =>
      Effect.map(Stream.mkUint8Array(content), (bytes) => {
        stored.set(key, { bytes, metadata });
      }),
    head: (key) =>
      Effect.sync(() =>
        Option.map(Option.fromUndefinedOr(stored.get(key)), ({ bytes, metadata }) => ({
          ...metadata,
          size: bytes.length,
        })),
      ),
    read: (key, range) => {
      const found = stored.get(key);
      if (found === undefined) {
        return Stream.fail(
          new FileStoreError({ reason: new NotFound({ message: `Nothing under ${key}` }) }),
        );
      }
      if (range === undefined) return Stream.succeed(found.bytes);
      const end = range.length === undefined ? found.bytes.length : range.offset + range.length;
      return Stream.succeed(found.bytes.subarray(range.offset, end));
    },
    remove: (key) =>
      Effect.sync(() => {
        stored.delete(key);
      }),
    removeAll: Effect.sync(() => {
      stored.clear();
    }),
  };
};

/**
 * A store in memory, empty when the layer is built: for tests.
 *
 * @category layers
 * @since 0.5.0
 */
export const layerMemory: Layer.Layer<FileStore> = Layer.sync(FileStore, () =>
  make(makeMemoryBackend()),
);

/**
 * The references of the files `ids` name, in their order, read from the store; none when the store lacks one of
 * them. It is what a host does with the IDs a client sends, whose own word for a file's name, type and size is not
 * taken.
 *
 * @category accessors
 * @since 0.5.0
 */
export const resolve = (
  ids: ReadonlyArray<FileId>,
): Effect.Effect<Option.Option<ReadonlyArray<FileRef>>, FileStoreError, FileStore> =>
  Effect.gen(function* () {
    const store = yield* FileStore;
    const found = yield* Effect.forEach(ids, store.get, { concurrency: 8 });
    return Option.all(found);
  });

/**
 * Removes every file of the Session, for a host that deletes it: `host.destroy(FileStore.destroy)`.
 *
 * @category destructors
 * @since 0.5.0
 */
export const destroy: Effect.Effect<void, FileStoreError, FileStore> = Effect.gen(function* () {
  const store = yield* FileStore;
  yield* store.destroy;
});
