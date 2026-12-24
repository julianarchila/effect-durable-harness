/**
 * The Session's sandbox: one machine with files and processes, where the Session's tools run commands. Every
 * conversation shares it, forks and subagents included. The Session stores the sandbox's reference and every use
 * reconnects from it, so a rerun after a crash, a deploy or an eviction finds the same one.
 *
 * `Tools` gives it to a model. A tool of yours reaches it with `forCall`, and the Session's host with `forSession`: to
 * put a file a person uploaded where the commands find it, or to read one they left.
 */
import type * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Doc from "@effect-durable-harness/core/Doc";
import { Session } from "@effect-durable-harness/core/Session";
import type { Tx, TxDocError } from "@effect-durable-harness/core/Tx";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { SandboxProvider, SandboxRef } from "./SandboxProvider.ts";

const SandboxDoc = Doc.make("sandbox.session", {
  version: 1,
  scope: "session",
  schema: Schema.Struct({ ref: Schema.optionalKey(SandboxRef) }),
  initial: () => ({}),
  checkpointWhen: () => false,
});

/** The Session's one sandbox, for the provider. */
const KEY = "session";

type Stored = Option.Option<{ readonly ref?: SandboxRef | undefined }>;

const refOf = (stored: Stored) => Option.flatMap(stored, (doc) => Option.fromUndefinedOr(doc.ref));

/**
 * Connects to the stored sandbox, or makes one and commits it. A crash between `ensure` and the commit is safe: the
 * next use ensures the same key and finds the sandbox. Of two uses that race, the second takes the first's.
 */
const connectOrMake = Effect.fnUntraced(function* <E, R>(
  stored: Stored,
  commit: (change: Effect.Effect<SandboxRef, TxDocError, Tx>) => Effect.Effect<SandboxRef, E, R>,
) {
  const provider = yield* SandboxProvider;
  const make = Effect.fnUntraced(function* (gone: SandboxRef | undefined) {
    const made = yield* provider.ensure(KEY);
    const kept = yield* commit(
      Effect.gen(function* () {
        const doc = yield* SandboxDoc.get();
        if (doc.ref !== undefined && doc.ref.id !== gone?.id) return doc.ref;
        doc.ref = made;
        return made;
      }),
    );
    return yield* provider.connect(kept);
  });
  const ref = refOf(stored);
  if (Option.isNone(ref)) return yield* make(undefined);
  return yield* provider
    .connect(ref.value)
    .pipe(Effect.catchReason("SandboxError", "NotFound", () => make(ref.value)));
});

/**
 * The sandbox, for a tool's own code: made on first use.
 *
 * @category constructors
 * @since 0.0.0
 */
export const forCall = Effect.fn("Sandbox.forCall")(function* (call: AgentTool.Call) {
  return yield* connectOrMake(yield* call.snapshot(SandboxDoc), call.commit);
});

/**
 * The sandbox, for the Session's host: made on first use. A failure of the Session itself is a defect.
 *
 * @category constructors
 * @since 0.0.0
 */
export const forSession = Effect.gen(function* () {
  const session = yield* Session;
  const stored = yield* Effect.orDie(session.snapshot(SandboxDoc));
  return yield* connectOrMake(stored, (change) => Effect.orDie(session.commit(change)));
}).pipe(Effect.withSpan("Sandbox.forSession"));

/**
 * The sandbox if the Session has one, for a tool's `cancel`: cleaning up makes none.
 *
 * @category constructors
 * @since 0.0.0
 */
export const existing = Effect.fn("Sandbox.existing")(function* (call: AgentTool.Call) {
  const provider = yield* SandboxProvider;
  const ref = refOf(yield* call.snapshot(SandboxDoc));
  if (Option.isNone(ref)) return Option.none();
  return yield* provider.connect(ref.value).pipe(
    Effect.map(Option.some),
    Effect.catchReason("SandboxError", "NotFound", () => Effect.succeed(Option.none())),
  );
});

/**
 * Deletes the sandbox, for a host that deletes the Session: `host.destroy(Sandbox.destroy)`, which first ends the
 * work that uses it. The reference stays, so a run that failed halfway can be repeated.
 *
 * @category destructors
 * @since 0.0.0
 */
export const destroy = Effect.gen(function* () {
  const provider = yield* SandboxProvider;
  const session = yield* Session;
  const ref = refOf(yield* Effect.orDie(session.snapshot(SandboxDoc)));
  if (Option.isSome(ref)) yield* provider.destroy(ref.value);
}).pipe(Effect.withSpan("Sandbox.destroy"));
