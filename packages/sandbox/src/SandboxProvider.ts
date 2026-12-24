/**
 * What a platform gives a Session to run commands in: `SandboxProvider` makes, reaches and deletes sandboxes. A
 * platform with a Linux machine implements one operation, running a program to its end, and gets the rest from
 * `Posix.make`. Only an author of a provider needs this module: an application uses `Sandbox` and `SandboxTools`.
 */
import * as Context from "effect/Context";
import type * as Effect from "effect/Effect";
import type { Sandbox, SandboxError, SandboxRef } from "./Sandbox.ts";

/**
 * A platform that makes and reaches the sandboxes of one Session.
 *
 * @stability unstable
 * @category services
 * @since 0.4.0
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
    readonly connect: (ref: SandboxRef) => Effect.Effect<Sandbox, SandboxError>;
    /** Deletes a sandbox with its files and processes. A no-op for one that is gone. */
    readonly destroy: (ref: SandboxRef) => Effect.Effect<void, SandboxError>;
    /** Where a process in the sandbox reaches the Session's bridge (`Bridge`), without a trailing slash. */
    readonly bridgeUrl: string;
  }
>()("@effect-durable-harness/sandbox/SandboxProvider") {}
