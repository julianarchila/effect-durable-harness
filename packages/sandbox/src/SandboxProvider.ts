/**
 * What a platform gives a Session to run commands in: `SandboxProvider` makes, reaches and deletes sandboxes, and a
 * connected one is a `Handle`. A platform with a Linux machine implements one operation, running a program to its end,
 * and gets its `Handle` from `Posix.handle`.
 */
import type { OutputSkip } from "@effect-durable-harness/core/AgentTool";
import type { TaskId } from "@effect-durable-harness/core/Ids";
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";
import type * as Option from "effect/Option";
import * as Schema from "effect/Schema";

/**
 * What the Session stores of a sandbox: enough to reconnect, never a live handle.
 *
 * @category models
 * @since 0.0.0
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
 * @since 0.0.0
 */
export class NotFound extends Schema.TaggedError<NotFound>()("NotFound", {
  message: Schema.String,
}) {}

/**
 * The platform did not start, reach or answer for the sandbox; a later try may work.
 *
 * @category errors
 * @since 0.0.0
 */
export class Unavailable extends Schema.TaggedError<Unavailable>()("Unavailable", {
  message: Schema.String,
  cause: Schema.optionalKey(Schema.Defect()),
}) {}

/**
 * The sandbox answered, and could not do it: a path that cannot be written, an image that lacks a program.
 *
 * @category errors
 * @since 0.0.0
 */
export class Refused extends Schema.TaggedError<Refused>()("Refused", {
  message: Schema.String,
}) {}

/**
 * A sandbox operation failed. Handle one reason with `Effect.catchReason`.
 *
 * @category errors
 * @since 0.0.0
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
 * @since 0.0.0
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
 * @since 0.0.0
 */
export type ProcessStatus =
  | { readonly _tag: "Running" }
  | { readonly _tag: "Exited"; readonly exitCode: number }
  | { readonly _tag: "Missing" };

/**
 * Where a process reaches the call that started it (`Bridge`).
 *
 * @category models
 * @since 0.0.0
 */
export interface ProcessBridge {
  /** The call's own address: the process's exit goes to `<url>/exit`, its tool calls to `<url>/<key>`. */
  readonly url: string;
  /** Sent as `authorization: Bearer <token>`. */
  readonly token: string;
  readonly taskId: TaskId;
}

/**
 * Options of `Handle.spawn`.
 *
 * @category models
 * @since 0.0.0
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
 * @since 0.0.0
 */
export interface ProcessOutput {
  readonly text: string;
  readonly skipped: OutputSkip | undefined;
}

/**
 * A connected sandbox. Cheap to build: connecting holds nothing that needs closing.
 *
 * @category models
 * @since 0.0.0
 */
export interface Handle {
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

/**
 * A platform that makes and reaches the sandboxes of one Session.
 *
 * @category services
 * @since 0.0.0
 */
export class SandboxProvider extends Context.Service<
  SandboxProvider,
  {
    /**
     * Makes the sandbox for `key`, or finds the one an earlier call made for it. Keys are the Session's own: a
     * provider that serves several Sessions from one account adds the Session's identity.
     */
    readonly ensure: (key: string) => Effect.Effect<SandboxRef, SandboxError>;
    /** Reconnects to a stored sandbox, starting it again when it stopped. `NotFound` when it is gone for good. */
    readonly connect: (ref: SandboxRef) => Effect.Effect<Handle, SandboxError>;
    /** Deletes a sandbox with its files and processes. A no-op for one that is gone. */
    readonly destroy: (ref: SandboxRef) => Effect.Effect<void, SandboxError>;
    /** Where a process in the sandbox reaches the Session's bridge (`Bridge`), without a trailing slash. */
    readonly bridgeUrl: string;
  }
>()("@effect-durable-harness/sandbox/SandboxProvider") {}
