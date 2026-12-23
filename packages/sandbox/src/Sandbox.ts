/**
 * A sandbox: a place with files and processes where a conversation's tools run commands. The kernel never holds a
 * live handle: a conversation document keeps the sandbox's reference, and every use reconnects from it, so a rerun
 * after a crash, a deploy or an eviction finds the same sandbox.
 *
 * A platform is a `SandboxProvider` layer (memory for tests, Cloudflare Containers, E2B, ...). Its requirements
 * bubble up to `Harness.layer` like any tool's.
 */
import type * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Doc from "@effect-durable-harness/core/Doc";
import { Harness } from "@effect-durable-harness/core/Harness";
import { Session } from "@effect-durable-harness/core/Session";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

/** What a stored sandbox is: enough to reconnect, never a live handle. */
export const SandboxRef = Schema.Struct({
  /** The provider that made it, e.g. `memory`, `cloudflare.container`. */
  provider: Schema.String,
  /** The provider's id for it. */
  id: Schema.String,
});
export type SandboxRef = typeof SandboxRef.Type;

/** A sandbox operation failed: the platform's failure is the cause. */
export class SandboxError extends Schema.TaggedError<SandboxError>()("SandboxError", {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

/** A command run to completion. */
export interface ExecResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

/** What `spawn` did: started the process, or found the one an earlier run started under the id. */
export type SpawnResult = { readonly _tag: "Started" } | { readonly _tag: "AlreadyStarted" };

/** A spawned process, as its run directory tells: still running, exited, or gone (the sandbox was reset). */
export type ProcessStatus =
  | { readonly _tag: "Running" }
  | { readonly _tag: "Exited"; readonly exitCode: number }
  | { readonly _tag: "Missing" };

/** Options of `Handle.spawn`. */
export interface SpawnOptions {
  /** Names the run; the same id never starts a second process. Letters, digits, `_` and `-`. */
  readonly id: string;
  /** A shell line. */
  readonly command: string;
  readonly cwd?: string | undefined;
  readonly env?: Readonly<Record<string, string>> | undefined;
}

/** A connected sandbox. Cheap to build: connecting holds nothing that needs closing. */
export interface Handle {
  readonly ref: SandboxRef;
  /** Runs a shell line to completion. Not idempotent: callers decide whether a rerun may repeat it. */
  readonly exec: (
    command: string,
    options?: { readonly cwd?: string | undefined },
  ) => Effect.Effect<ExecResult, SandboxError>;
  readonly readFile: (path: string) => Effect.Effect<Option.Option<string>, SandboxError>;
  readonly writeFile: (path: string, content: string) => Effect.Effect<void, SandboxError>;
  /**
   * Starts `command` detached from this caller, once per `id`: the sandbox claims the id atomically (a run
   * directory), so a rerun after a crash finds the process instead of starting it again. The process outlives
   * the caller, the Durable Object's eviction included; its output and exit code stay in the run directory.
   */
  readonly spawn: (options: SpawnOptions) => Effect.Effect<SpawnResult, SandboxError>;
  readonly status: (id: string) => Effect.Effect<ProcessStatus, SandboxError>;
  /** The run's combined output, its tail when longer than `maxBytes`. */
  readonly output: (id: string, maxBytes: number) => Effect.Effect<string, SandboxError>;
  /** Kills the run's process group; a no-op once it exited. */
  readonly kill: (id: string) => Effect.Effect<void, SandboxError>;
}

/** A platform that makes and reaches sandboxes. */
export class SandboxProvider extends Context.Service<
  SandboxProvider,
  {
    /** Makes the sandbox for `key`, or finds the one an earlier call made for it. */
    readonly ensure: (key: string) => Effect.Effect<SandboxRef, SandboxError>;
    /** Reconnects to a stored sandbox, starting it again when it stopped. */
    readonly connect: (ref: SandboxRef) => Effect.Effect<Handle, SandboxError>;
    /** Deletes a sandbox with its files and processes. A no-op for one that is gone. */
    readonly destroy: (ref: SandboxRef) => Effect.Effect<void, SandboxError>;
    /** Where a process inside the sandbox reaches the bridge (`Bridge`), e.g. `http://harness.internal`. */
    readonly bridgeUrl: string;
  }
>()("@effect-durable-harness/sandbox/Sandbox/SandboxProvider") {}

/**
 * The conversation's sandbox. A fork starts without one (`initial`) and asks the provider for its own on first use,
 * empty: a fork does not copy its parent's files. A provider with one sandbox per host object (Cloudflare) returns
 * the same sandbox to every conversation, so there conversations and forks share one filesystem.
 */
export const SandboxDoc = Doc.make("sandbox.conversation", {
  version: 1,
  scope: "conversation",
  history: "latest",
  fork: "initial",
  schema: Schema.Struct({ ref: Schema.optionalKey(SandboxRef) }),
  initial: () => ({}),
  checkpointWhen: () => false,
});

/**
 * The calling conversation's sandbox, made on first use. A crash between `ensure` and the commit is safe: the
 * next call ensures the same key and finds the sandbox. Two calls racing commit the first ref; the second's
 * `ensure` returned the same sandbox, by key.
 */
export const acquire = Effect.fnUntraced(function* (call: AgentTool.Call) {
  const provider = yield* SandboxProvider;
  const stored = Option.flatMap(yield* call.snapshot(SandboxDoc, call.conversationId), (doc) =>
    Option.fromUndefinedOr(doc.ref),
  );
  if (Option.isSome(stored)) return yield* provider.connect(stored.value);
  const made = yield* provider.ensure(`conversation-${call.conversationId}`);
  const ref = yield* call.commit(
    Effect.gen(function* () {
      const doc = yield* SandboxDoc.get(call.conversationId);
      if (doc.ref !== undefined) return doc.ref;
      doc.ref = made;
      return made;
    }),
  );
  return yield* provider.connect(ref);
});

/**
 * Destroys the sandbox of every conversation, for a host that deletes the Session: `host.destroy(Sandbox.destroyAll)`,
 * which first ends the work that uses them. The references stay, so a run that failed halfway can be repeated.
 */
export const destroyAll = Effect.gen(function* () {
  const provider = yield* SandboxProvider;
  const harness = yield* Harness;
  const session = yield* Session;
  const conversations = yield* Stream.runCollect(harness.conversations());
  const refs = new Map<string, SandboxRef>();
  for (const { id } of conversations) {
    const doc = yield* session.snapshot(SandboxDoc, id);
    // Conversations may share one sandbox.
    if (Option.isSome(doc) && doc.value.ref !== undefined)
      refs.set(doc.value.ref.id, doc.value.ref);
  }
  // One that fails does not keep the others: every sandbox is tried, then the first failure is the answer.
  const failures: Array<SandboxError> = [];
  for (const ref of refs.values()) {
    yield* Effect.catch(provider.destroy(ref), (error) => Effect.sync(() => failures.push(error)));
  }
  if (failures[0] !== undefined) return yield* failures[0];
});

/** A run id from a call key: the characters a path and a shell word take without quoting. */
export const runId = (key: string): string => key.replace(/[^A-Za-z0-9_-]/gu, "_");
