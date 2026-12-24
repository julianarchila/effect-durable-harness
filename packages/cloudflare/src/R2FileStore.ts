/**
 * The Session's `FileStore` on R2. One bucket serves every Session: a Session's files live under its own prefix,
 * the Durable Object's id.
 *
 * ```ts
 * // In the object: the bucket is bound once per isolate, the prefix is the instance's.
 * export const SessionLive = Session.make(
 *   Effect.gen(function* () {
 *     const bucket = yield* Cloudflare.R2.ReadWriteBucket(Uploads);
 *     const agent = yield* Host.agent(ChatAgent.pipe(Layer.provideMerge(R2FileStore.layer(bucket))));
 *     return Effect.gen(function* () {
 *       const host = yield* agent.start;
 *       return host.methods<SessionMethods>({ destroy: () => host.destroy(FileStore.destroy) });
 *     });
 *   }),
 * ).pipe(Layer.provide(Cloudflare.R2.ReadWriteBucketBinding));
 *
 * // In the Worker: an upload or a download reaches the same files without waking the object.
 * const store = R2FileStore.make(bucket, { prefix: sessions.idFromName(name).toString() });
 * ```
 *
 * @since 0.5.0
 */
import * as FileStore from "@effect-durable-harness/files/FileStore";
import * as Cloudflare from "@alchemy.run/cloudflare";
import type { ReadWriteBucketClient } from "@alchemy.run/cloudflare/R2";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as Host from "./Host.ts";

/**
 * Options of `make`.
 *
 * @category models
 * @since 0.5.0
 */
export interface Options extends FileStore.MakeOptions {
  /** What sets this Session's files apart in the bucket: the object's id, `namespace.idFromName(name).toString()`. */
  readonly prefix: string;
}

/**
 * The size of a part of a multipart upload. R2 takes parts of one size, of 5 MiB or more, but for the last.
 */
const PART_BYTES = 5 * 1024 * 1024;

/** How many keys one `delete` takes. */
const DELETE_KEYS = 1000;

const failed = (message: string) => (cause: unknown) =>
  new FileStore.FileStoreError({ reason: new FileStore.Unavailable({ message, cause }) });

const nothing = (key: string) =>
  new FileStore.FileStoreError({
    reason: new FileStore.NotFound({ message: `Nothing under ${key}` }),
  });

const r2Range = (range: FileStore.ByteRange) =>
  range.length === undefined
    ? { offset: range.offset }
    : { offset: range.offset, length: range.length };

const concat = (chunks: ReadonlyArray<Uint8Array>, length: number): Uint8Array => {
  const bytes = new Uint8Array(length);
  let at = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, at);
    at += chunk.length;
  }
  return bytes;
};

const decodeName = Option.liftThrowable(decodeURIComponent);

/** A file's metadata as R2 keeps it with the object. Its values travel as headers, so a name is written in ASCII. */
const customMetadata = (metadata: FileStore.FileMetadata) => ({
  name: encodeURIComponent(metadata.name),
  mediaType: metadata.mediaType,
});

/** What `head` answers for an object, or none for one this store did not write. */
const fileOf = (object: {
  readonly size: number;
  readonly customMetadata?: Record<string, string> | undefined;
}) =>
  Option.gen(function* () {
    const name = yield* Option.flatMap(
      Option.fromUndefinedOr(object.customMetadata?.["name"]),
      decodeName,
    );
    const mediaType = yield* Option.fromUndefinedOr(object.customMetadata?.["mediaType"]);
    return { name, mediaType, size: object.size };
  });

/**
 * The backend over `bucket`, with every key under `prefix`.
 *
 * @stability unstable
 * @category constructors
 * @since 0.5.0
 */
export const makeBackend = (
  bucket: ReadWriteBucketClient,
  prefix: string,
): FileStore.FileStoreBackend => {
  const under = `${prefix}/`;
  const store = failed("The file could not be stored");

  /** A stream whose length is known goes to R2 as it comes: R2 stores the object when the last byte arrives. */
  const writeSized = <E>(
    key: string,
    content: Stream.Stream<Uint8Array, E>,
    size: number,
    metadata: FileStore.FileMetadata,
  ) =>
    Effect.gen(function* () {
      // R2 reports a stream's failure as its own; the stream's is kept to fail with.
      let failure: Cause.Cause<E> | undefined;
      // R2 reads the stream on a fiber of its own, which an interruption here does not reach. Cutting the stream
      // does: R2 stores no object of fewer bytes than it was told.
      const interrupted = yield* Deferred.make<void>();
      const watched = content.pipe(
        Stream.tapCause((cause) =>
          Effect.sync(() => {
            failure = cause;
          }),
        ),
        Stream.interruptWhen(Deferred.await(interrupted)),
      );
      const exit = yield* bucket
        .put(key, watched, { contentLength: size, customMetadata: customMetadata(metadata) })
        .pipe(
          Effect.onInterrupt(() => Deferred.succeed(interrupted, undefined)),
          Effect.exit,
        );
      if (Exit.isSuccess(exit)) return;
      if (failure !== undefined) return yield* Effect.failCause(failure);
      return yield* Effect.mapError(Effect.failCause(exit.cause), store);
    });

  /**
   * A stream of unknown length is read a part at a time. One that fits in a part is a plain `put`; a longer one is
   * a multipart upload, which R2 shows only once it completes.
   */
  const writeUnsized = <E>(
    key: string,
    content: Stream.Stream<Uint8Array, E>,
    metadata: FileStore.FileMetadata,
  ) =>
    Effect.gen(function* () {
      const options = { customMetadata: customMetadata(metadata) };
      /** The upload, once the stream outgrew one part. */
      let multipart: Cloudflare.R2.MultipartUpload | undefined;
      const parts: Array<R2UploadedPart> = [];
      let pending: Array<Uint8Array> = [];
      let filled = 0;
      const flush = Effect.gen(function* () {
        multipart ??= yield* Effect.mapError(bucket.createMultipartUpload(key, options), store);
        const part = concat(pending, filled);
        pending = [];
        filled = 0;
        parts.push(yield* Effect.mapError(multipart.uploadPart(parts.length + 1, part), store));
      });
      const body = Effect.gen(function* () {
        yield* Stream.runForEach(content, (chunk) =>
          Effect.gen(function* () {
            let from = 0;
            while (from < chunk.length) {
              // A full part is sent only when more follows, so the last part is never empty.
              if (filled === PART_BYTES) yield* flush;
              const take = Math.min(PART_BYTES - filled, chunk.length - from);
              pending.push(chunk.subarray(from, from + take));
              filled += take;
              from += take;
            }
          }),
        );
        // The last request is not interrupted: it runs to its answer, so the caller is never told of an interruption
        // while R2 stores the object.
        if (multipart === undefined) {
          const whole = bucket.put(key, concat(pending, filled), options);
          yield* Effect.uninterruptible(Effect.mapError(whole, store));
          return;
        }
        yield* flush;
        yield* Effect.uninterruptible(Effect.mapError(multipart.complete(parts), store));
      });
      // Parts of an upload that is not completed are no object; aborting frees them now, not in R2's own time.
      yield* Effect.onError(body, () =>
        multipart === undefined ? Effect.void : Effect.ignore(multipart.abort()),
      );
    });

  const removeAll = Effect.gen(function* () {
    let cursor: string | undefined;
    do {
      const listed = yield* bucket.list(
        cursor === undefined
          ? { prefix: under, limit: DELETE_KEYS }
          : { prefix: under, limit: DELETE_KEYS, cursor },
      );
      if (listed.objects.length > 0) {
        yield* bucket.delete(listed.objects.map((object) => object.key));
      }
      cursor = listed.truncated ? listed.cursor : undefined;
    } while (cursor !== undefined);
  });

  const head = (key: string) =>
    Host.withRuntimeContext(bucket.head(under + key)).pipe(
      Effect.mapBoth({
        onFailure: failed("The file could not be found"),
        onSuccess: (object) => Option.flatMap(Option.fromNullOr(object), fileOf),
      }),
    );

  const unread = failed("The file could not be read");

  /** The bytes R2 has for a range. It refuses one that starts at the object's end or past it, which is nothing. */
  const read = (key: string, range: FileStore.ByteRange | undefined) =>
    Host.withRuntimeContext(
      bucket.get(under + key, range === undefined ? undefined : { range: r2Range(range) }),
    ).pipe(
      Effect.map((object) =>
        object === null ? Stream.fail(nothing(key)) : Stream.mapError(object.body, unread),
      ),
      Effect.catch((cause) =>
        range === undefined
          ? Effect.fail(unread(cause))
          : Effect.flatMap(head(key), (found) => {
              if (Option.isNone(found)) return Effect.fail(nothing(key));
              return range.offset >= found.value.size
                ? Effect.succeed(Stream.empty)
                : Effect.fail(unread(cause));
            }),
      ),
    );

  return {
    write: (key, content, { size, metadata }) =>
      Effect.contextWith((context) => {
        const provided = Stream.provideContext(content, context);
        return Host.withRuntimeContext(
          size === undefined || size === 0
            ? writeUnsized(under + key, provided, metadata)
            : writeSized(under + key, provided, size, metadata),
        );
      }),
    head,
    read: (key, range) => Stream.unwrap(read(key, range)),
    remove: (key) =>
      Host.withRuntimeContext(bucket.delete(under + key)).pipe(
        Effect.mapError(failed("The file could not be removed")),
      ),
    removeAll: Host.withRuntimeContext(removeAll).pipe(
      Effect.mapError(failed("The files could not be removed")),
    ),
  };
};

/**
 * The store of the Session whose files are under `options.prefix`. Its operations run where Alchemy's clients do:
 * in a Durable Object, or in a Worker's `fetch`.
 *
 * @category constructors
 * @since 0.5.0
 */
export const make = (
  bucket: ReadWriteBucketClient,
  options: Options,
): FileStore.FileStore["Service"] => FileStore.make(makeBackend(bucket, options.prefix), options);

/**
 * The store of the Session this Durable Object holds, over `bucket`, the object's
 * `yield* Cloudflare.R2.ReadWriteBucket(Bucket)` from its isolate phase. Its prefix is the object's id, which a
 * Worker computes as `namespace.idFromName(name).toString()`.
 *
 * @category layers
 * @since 0.5.0
 */
export const layer = (
  bucket: ReadWriteBucketClient,
  options: FileStore.MakeOptions = {},
): Layer.Layer<FileStore.FileStore, never, Cloudflare.DurableObjectState> =>
  Layer.effect(
    FileStore.FileStore,
    Effect.gen(function* () {
      const state = yield* Cloudflare.DurableObjectState;
      return make(bucket, { ...options, prefix: state.id.toString() });
    }),
  );
