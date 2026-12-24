/**
 * The Session's sandbox: one machine with files and processes, where the Session's tools run commands. Every
 * conversation shares it, forks and subagents included. The Session stores the sandbox's reference and every use
 * reconnects from it, so a rerun after a crash, a deploy or an eviction finds the same one.
 *
 * `SandboxTools` gives it to a model. A tool of yours reaches it with `forCall`, and the Session's host with `forSession`: to
 * put a file a person uploaded where the commands find it, or to read one they left.
 */
import type * as AgentTool from "@effect-durable-harness/core/AgentTool";
import type { TaskId } from "@effect-durable-harness/core/Ids";
import * as Doc from "@effect-durable-harness/core/Doc";
import { type CommitError, Session } from "@effect-durable-harness/core/Session";
import type { RuntimeDocumentError } from "@effect-durable-harness/core/Task";
import type { Tx, TxDocError } from "@effect-durable-harness/core/Tx";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as Stream from "effect/Stream";
import { SandboxProvider } from "./SandboxProvider.ts";

/**
 * What the Session stores of a sandbox: enough to reconnect, never a live handle.
 *
 * @category models
 * @since 0.4.0
 */
export const SandboxRef = Schema.Struct({
  /** The provider that made it, e.g. `memory`, `cloudflare.container`. */
  provider: Schema.String,
  /** The provider's id for it. */
  id: Schema.String,
});
export type SandboxRef = typeof SandboxRef.Type;

/**
 * The provider has no such sandbox any more. The next use of the Session's sandbox makes another.
 *
 * @category errors
 * @since 0.4.0
 */
export class NotFound extends Schema.TaggedError<NotFound>()("NotFound", {
  message: Schema.String,
}) {}

/**
 * The platform did not start, reach or answer for the sandbox; a later try may work.
 *
 * @category errors
 * @since 0.4.0
 */
export class Unavailable extends Schema.TaggedError<Unavailable>()("Unavailable", {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

/**
 * The sandbox answered, and could not do it: a path that cannot be written, an image that lacks a program.
 *
 * @category errors
 * @since 0.4.0
 */
export class Refused extends Schema.TaggedError<Refused>()("Refused", {
  message: Schema.String,
}) {}

/**
 * A sandbox operation failed. Handle one reason with `Effect.catchReason`.
 *
 * @category errors
 * @since 0.4.0
 */
export class SandboxError extends Schema.TaggedError<SandboxError>()("SandboxError", {
  reason: Schema.Union([NotFound, Unavailable, Refused]),
}) {
  override readonly cause = this.reason;

  override get message(): string {
    return this.reason.message;
  }
}

/**
 * A command run to its end.
 *
 * @category models
 * @since 0.4.0
 */
export interface ExecResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

/**
 * A spawned process: still running, exited, or missing (never started, or its sandbox was replaced). One that ended
 * without leaving its exit code has -1.
 *
 * @category models
 * @since 0.4.0
 */
export type ProcessStatus =
  | { readonly _tag: "Running" }
  | { readonly _tag: "Exited"; readonly exitCode: number }
  | { readonly _tag: "Missing" };

/**
 * Where a process reaches the call that started it (`Bridge`).
 *
 * @stability unstable
 * @category models
 * @since 0.4.0
 */
export interface ProcessBridge {
  /** The call's own address: the process's exit goes to `<url>/exit`, its tool calls to `<url>/<key>`. */
  readonly url: string;
  /** Sent as `authorization: Bearer <token>`. */
  readonly token: string;
  readonly taskId: TaskId;
}

/**
 * Options of `Sandbox.spawn`.
 *
 * @stability unstable
 * @category models
 * @since 0.4.0
 */
export interface SpawnOptions {
  /** Names the process. Letters, digits, `_` and `-`. */
  readonly id: string;
  /** A shell script. */
  readonly command: string;
  /** Default: the image's working directory. In one that does not exist the process says so and exits 1. */
  readonly cwd?: string | undefined;
  /** Directories to search before the image's own, by variable: `{ PATH: "/opt/tools" }`. */
  readonly searchPaths?: Readonly<Record<string, string>> | undefined;
  readonly bridge: ProcessBridge;
}

/**
 * What a process printed: its text, and what was left out before it.
 *
 * @category models
 * @since 0.4.0
 */
export interface ProcessOutput {
  readonly text: string;
  readonly skipped: AgentTool.OutputSkip | undefined;
}

/**
 * A part of a file's bytes: from `offset`, `length` of them or the rest.
 *
 * @category models
 * @since 0.5.0
 */
export interface FileRange {
  readonly offset: number;
  readonly length?: number | undefined;
}

/**
 * A connected sandbox. Cheap to build: connecting holds nothing that needs closing.
 *
 * @category models
 * @since 0.4.0
 */
export interface Sandbox {
  readonly ref: SandboxRef;
  /** Runs a shell line to its end. Not idempotent: callers decide whether a rerun may repeat it. */
  readonly exec: (
    command: string,
    options?: { readonly cwd?: string | undefined },
  ) => Effect.Effect<ExecResult, SandboxError>;
  /** The file's bytes, or none when it cannot be read. */
  readonly readFile: (path: string) => Effect.Effect<Option.Option<Uint8Array>, SandboxError>;
  /** Writes the file whole, with its missing directories: a reader never sees half of it. */
  readonly writeFile: (
    path: string,
    content: string | Uint8Array,
    options?: { readonly executable?: boolean | undefined },
  ) => Effect.Effect<void, SandboxError>;
  /**
   * The file's bytes as they are read, a piece at a time, or the `range` of them: for a file too large to hold
   * whole. Fails `Refused` when the file cannot be read.
   */
  readonly read: (path: string, range?: FileRange) => Stream.Stream<Uint8Array, SandboxError>;
  /**
   * Writes the file from a stream, with its missing directories, a piece at a time: for content too large to hold
   * whole. It is written beside `path` and moved there once the stream ends, so a reader never sees half of it, and
   * a stream that fails leaves nothing.
   */
  readonly write: <E, R>(
    path: string,
    content: Stream.Stream<Uint8Array, E, R>,
    options?: { readonly executable?: boolean | undefined },
  ) => Effect.Effect<void, SandboxError | E, R>;
  /** The size in bytes of each of `paths`, in their order; none for one that is not a file. */
  readonly sizes: (
    paths: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<Option.Option<number>>, SandboxError>;
  /**
   * Starts `command` detached from this caller, at most once per `id`: a repeated call finds what the first one did,
   * and an id that was killed never starts. The process outlives the caller and its host. It gets the bridge as
   * `HARNESS_BRIDGE` and `HARNESS_TOKEN`, and when it ends the sandbox posts its exit code there (the `Exit` of
   * `BridgeMessage`), retried while the host is away: without that, a call learns of the exit only when it checks on
   * the process.
   */
  readonly spawn: (options: SpawnOptions) => Effect.Effect<void, SandboxError>;
  readonly status: (id: string) => Effect.Effect<ProcessStatus, SandboxError>;
  /** What the process printed, stdout and stderr together: its last `maxBytes`. */
  readonly output: (id: string, maxBytes: number) => Effect.Effect<ProcessOutput, SandboxError>;
  /**
   * Ends the process and what it started, by force if they do not end on their own. One that has not started yet
   * never will: a `spawn` cut off halfway may still reach the sandbox after this.
   */
  readonly kill: (id: string) => Effect.Effect<void, SandboxError>;
}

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
 * @since 0.4.0
 */
export const forCall: (
  call: AgentTool.Call,
) => Effect.Effect<Sandbox, SandboxError | CommitError | RuntimeDocumentError, SandboxProvider> =
  Effect.fn("Sandbox.forCall")(function* (call) {
    return yield* connectOrMake(yield* call.snapshot(SandboxDoc), call.commit);
  });

/**
 * The sandbox, for the Session's host: made on first use. A failure of the Session itself is a defect.
 *
 * @category constructors
 * @since 0.4.0
 */
export const forSession: Effect.Effect<Sandbox, SandboxError, SandboxProvider | Session> =
  Effect.gen(function* () {
    const session = yield* Session;
    const stored = yield* Effect.orDie(session.snapshot(SandboxDoc));
    return yield* connectOrMake(stored, (change) => Effect.orDie(session.commit(change)));
  }).pipe(Effect.withSpan("Sandbox.forSession"));

/**
 * The sandbox if the Session has one, for a tool's `cancel`: cleaning up makes none.
 *
 * @category constructors
 * @since 0.4.0
 */
export const existing: (
  call: AgentTool.Call,
) => Effect.Effect<Option.Option<Sandbox>, SandboxError | RuntimeDocumentError, SandboxProvider> =
  Effect.fn("Sandbox.existing")(function* (call) {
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
 * @since 0.4.0
 */
export const destroy: Effect.Effect<void, SandboxError, SandboxProvider | Session> = Effect.gen(
  function* () {
    const provider = yield* SandboxProvider;
    const session = yield* Session;
    const ref = refOf(yield* Effect.orDie(session.snapshot(SandboxDoc)));
    if (Option.isSome(ref)) yield* provider.destroy(ref.value);
  },
).pipe(Effect.withSpan("Sandbox.destroy"));
