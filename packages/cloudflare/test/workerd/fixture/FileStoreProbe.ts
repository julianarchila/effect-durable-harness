import { FileId } from "@effect-durable-harness/core/Message";
import * as FileStore from "@effect-durable-harness/files/FileStore";
import * as FileStoreConformance from "@effect-durable-harness/files/testing/FileStoreConformance";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as R2FileStore from "../../../src/R2FileStore.ts";
import type { CaseOutcome } from "./StorageConformance.ts";

/** One bucket for every object: each keeps its files under its own id. */
// The cases leave their files behind, and a stage is destroyed with them.
export const Files = Cloudflare.R2.Bucket("Files", { forceDestroy: true });

/**
 * Runs the `FileStore` conformance suite on `R2FileStore` in this object, one case per call. Each call should use a
 * fresh object name, so every case starts from an empty store. `text` reads a file as the object's store finds it,
 * for a test that stored it from the Worker.
 */
export default class FileStoreProbe extends Cloudflare.DurableObject<FileStoreProbe>()(
  "FileStoreProbe",
  Effect.gen(function* () {
    const bucket = yield* Cloudflare.R2.ReadWriteBucket(Files);
    const state = yield* Cloudflare.DurableObjectState;
    const store = (options?: FileStore.MakeOptions) =>
      R2FileStore.make(bucket, { ...options, prefix: state.id.toString() });
    // @effect-diagnostics-next-line returnEffectInGen:off
    return Effect.succeed({
      run: (index: number): Effect.Effect<CaseOutcome> => {
        const conformanceCase = FileStoreConformance.cases[index];
        if (conformanceCase === undefined) {
          return Effect.succeed({ ok: false, failure: `No conformance case ${index}` });
        }
        return conformanceCase.run.pipe(
          Effect.provide(R2FileStore.layer(bucket, conformanceCase.options)),
          Effect.provideService(Cloudflare.DurableObjectState, state),
          Effect.as<CaseOutcome>({ ok: true }),
          Effect.catchCause((cause) =>
            Effect.succeed<CaseOutcome>({ ok: false, failure: Cause.pretty(cause) }),
          ),
        );
      },
      text: (id: string): Effect.Effect<string> =>
        store()
          .read(FileId.make(id))
          .pipe(
            Stream.decodeText(),
            Stream.mkString,
            Effect.catch((error) => Effect.succeed(`failed: ${error.message}`)),
          ),
    });
  }).pipe(Effect.provide(Cloudflare.R2.ReadWriteBucketBinding)),
) {}
