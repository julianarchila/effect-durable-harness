/**
 * The bridge: how a process inside a sandbox reaches the harness while the tool call that started it runs.
 *
 * A tool call from the process is admitted as a nested call of that tool call (`Harness.executeTool`), under the
 * key the process chose (`c<seq>`): hooks, approvals, the transcript and the live view see it as any nested call,
 * and the parent is not woken. The kernel checks the tool against what the run admitted (`ToolContext.admit`). The
 * host answers the HTTP request with the nested call's result. A retried request names the same key and gets the
 * same call, so the tool runs once.
 *
 * The process's exit is a signal (`ExitSignal`) that wakes the parked run.
 *
 * The token only authenticates: it names the call's task. Once the call ends, its signals and admissions are
 * refused.
 *
 * Only the adapter of a platform needs this module: it serves the requests its sandboxes make.
 */
import { Harness } from "@effect-durable-harness/core/Harness";
import type { TaskId } from "@effect-durable-harness/core/Ids";
import * as Context from "effect/Context";
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { Base64Url } from "effect/encoding";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type { NestedToolExecutionResult } from "@effect-durable-harness/core/AgentTool";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import { EXIT_KEY, ExitSignal } from "./internal/exit.ts";

/**
 * The path under the provider's `bridgeUrl` a process posts to: `<prefix>/<taskId>/<key>`.
 *
 * @stability unstable
 * @category wire
 * @since 0.4.0
 */
export const PATH_PREFIX = "/__harness/bridge";

/**
 * What a process sends.
 *
 * @stability unstable
 * @category wire
 * @since 0.4.0
 */
export const BridgeMessage = Schema.Union([
  Schema.TaggedStruct("Call", {
    tool: Schema.String,
    args: Schema.Record(Schema.String, Schema.Json),
  }),
  Schema.TaggedStruct("Exit", { exitCode: Schema.Number }),
]);
export type BridgeMessage = typeof BridgeMessage.Type;

/**
 * Signs and checks bridge tokens: an HMAC of the call's task id.
 *
 * @stability unstable
 * @category services
 * @since 0.4.0
 */
export class BridgeSecret extends Context.Service<
  BridgeSecret,
  {
    readonly sign: (taskId: TaskId) => Effect.Effect<string>;
    readonly verify: (taskId: TaskId, token: string) => Effect.Effect<boolean>;
  }
>()("@effect-durable-harness/sandbox/Bridge/BridgeSecret") {}

/** What a token signs: the call's task id, under the bridge's own prefix. */
const payload = (taskId: TaskId) => new TextEncoder().encode(`sandbox.bridge:${taskId}`);

/**
 * `BridgeSecret` from a secret the host keeps. One per Session, since a token names only a task, and tasks have the same
 * ids in every Session. The same one across restarts, or running processes are refused.
 *
 * @stability unstable
 * @category layers
 * @since 0.4.0
 */
export const layerSecret = (secret: Redacted.Redacted<string>): Layer.Layer<BridgeSecret> =>
  Layer.effect(
    BridgeSecret,
    Effect.gen(function* () {
      const key = yield* Effect.promise(() =>
        crypto.subtle.importKey(
          "raw",
          new TextEncoder().encode(Redacted.value(secret)),
          { name: "HMAC", hash: "SHA-256" },
          false,
          ["sign", "verify"],
        ),
      );
      return BridgeSecret.of({
        sign: (taskId) =>
          Effect.promise(() => crypto.subtle.sign("HMAC", key, payload(taskId))).pipe(
            Effect.map((signature) => Base64Url.encode(new Uint8Array(signature))),
          ),
        verify: (taskId, token) =>
          Effect.gen(function* () {
            const signature = Base64Url.decode(token);
            if (signature._tag === "Failure") return false;
            const bytes = new Uint8Array(signature.success);
            return yield* Effect.promise(() =>
              crypto.subtle.verify("HMAC", key, bytes, payload(taskId)),
            );
          }),
      });
    }),
  );

/**
 * The bridge's request headers: the token, as `Bearer <token>`.
 *
 * @stability unstable
 * @category wire
 * @since 0.4.0
 */
export const BridgeHeaders = Schema.Struct({ authorization: Schema.String });

/**
 * What a tool call answers: the tool's value; `null` for an exit.
 *
 * @stability unstable
 * @category wire
 * @since 0.4.0
 */
export const BridgeOk = Schema.Struct({ ok: Schema.Json });
export type BridgeOk = typeof BridgeOk.Type;

/**
 * The token is missing or does not sign this call's task.
 *
 * @stability unstable
 * @category errors
 * @since 0.4.0
 */
export class BridgeUnauthorized extends Schema.TaggedError<BridgeUnauthorized>()(
  "BridgeUnauthorized",
  { message: Schema.String },
  { httpApiStatus: 401 },
) {}

/**
 * The message does not fit its key, the call refused it, or the tool rejected its arguments.
 *
 * @stability unstable
 * @category errors
 * @since 0.4.0
 */
export class BridgeInvalid extends Schema.TaggedError<BridgeInvalid>()(
  "BridgeInvalid",
  { message: Schema.String },
  { httpApiStatus: 400 },
) {}

/**
 * The call that started the process has ended: its signals are refused.
 *
 * @stability unstable
 * @category errors
 * @since 0.4.0
 */
export class BridgeCallEnded extends Schema.TaggedError<BridgeCallEnded>()(
  "BridgeCallEnded",
  { message: Schema.String },
  { httpApiStatus: 410 },
) {}

/**
 * The tool ran and failed, or the process may not call it.
 *
 * @stability unstable
 * @category errors
 * @since 0.4.0
 */
export class BridgeToolFailed extends Schema.TaggedError<BridgeToolFailed>()(
  "BridgeToolFailed",
  { message: Schema.String },
  { httpApiStatus: 422 },
) {}

/**
 * No result in time: the process retries with the same key and gets the same call.
 *
 * @stability unstable
 * @category errors
 * @since 0.4.0
 */
export class BridgeTimedOut extends Schema.TaggedError<BridgeTimedOut>()(
  "BridgeTimedOut",
  { message: Schema.String },
  { httpApiStatus: 504 },
) {}

/**
 * Every failure of `serve`, as an endpoint's `error` and an RPC boundary's `errors` list them.
 *
 * @stability unstable
 * @category errors
 * @since 0.4.0
 */
export const errors = [
  BridgeUnauthorized,
  BridgeInvalid,
  BridgeCallEnded,
  BridgeToolFailed,
  BridgeTimedOut,
] as const;
export type BridgeError = InstanceType<(typeof errors)[number]>;

/**
 * One request from a sandbox, as the host decoded it.
 *
 * @stability unstable
 * @category wire
 * @since 0.4.0
 */
export interface BridgeRequest {
  readonly taskId: TaskId;
  readonly key: string;
  /** The `authorization` header. */
  readonly authorization: string;
  readonly message: BridgeMessage;
}

/**
 * Answers a sandbox's request: checks the token, then signals the exit, or admits the tool call and waits for its
 * result, at most `timeout` (default 5 minutes).
 *
 * @stability unstable
 * @category constructors
 * @since 0.4.0
 */
export const serve: (
  request: BridgeRequest,
  options?: { readonly timeout?: Duration.Input | undefined },
) => Effect.Effect<BridgeOk, BridgeError, Harness | BridgeSecret> = Effect.fn("Bridge.serve")(
  function* (request, options) {
    const harness = yield* Harness;
    const secret = yield* BridgeSecret;
    const { taskId, key, message } = request;
    const token = request.authorization.startsWith("Bearer ") ? request.authorization.slice(7) : "";
    if (!(yield* secret.verify(taskId, token))) {
      return yield* new BridgeUnauthorized({ message: "Bad bridge token" });
    }
    if ((message._tag === "Exit") !== (key === EXIT_KEY)) {
      return yield* new BridgeInvalid({ message: `Key ${key} does not match a ${message._tag}` });
    }

    if (message._tag === "Exit") {
      const delivered = yield* harness
        .signal(taskId, ExitSignal, EXIT_KEY, { exitCode: message.exitCode })
        .pipe(Effect.orDie);
      if (delivered === "closed" || delivered === "not_found") return yield* ended;
      if (delivered === "invalid") return yield* new BridgeInvalid({ message: "Invalid exit" });
      return { ok: null };
    }

    const admission = yield* harness.executeTool(taskId, message.tool, message.args, { key }).pipe(
      Effect.catchTag("InvalidNestedCall", (error) =>
        Effect.fail(new BridgeInvalid({ message: error.message })),
      ),
      // The Session's own failures: the host answers 500 and the process retries.
      Effect.catchTag(
        ["CommitRejected", "ReadOnlySession", "SessionClosed", "SessionFailed", "StorageFailure"],
        Effect.die,
      ),
    );
    switch (admission._tag) {
      case "Closed":
      case "NotFound":
        return yield* ended;
      case "Refused":
        return yield* new BridgeToolFailed({
          message: `No tool ${message.tool} for this process`,
        });
    }
    const result = yield* admission.call.result.pipe(
      Effect.timeoutOption(options?.timeout ?? "5 minutes"),
      Effect.orDie,
    );
    if (Option.isNone(result)) {
      return yield* new BridgeTimedOut({ message: "No result yet: retry with the same key" });
    }
    if (!result.value.isError) return { ok: result.value.structuredOutput ?? null };
    if (result.value.diagnostics.some((diagnostic) => diagnostic.code === "caller_ended")) {
      return yield* ended;
    }
    const reason = errorText(result.value);
    if (result.value.diagnostics.some((diagnostic) => diagnostic.code === "invalid_arguments")) {
      return yield* new BridgeInvalid({ message: reason });
    }
    return yield* new BridgeToolFailed({ message: reason });
  },
);

const ended = Effect.suspend(() =>
  Effect.fail(new BridgeCallEnded({ message: "The call that started this process has ended" })),
);

const errorText = (result: NestedToolExecutionResult): string => {
  const messages = result.diagnostics
    .map((diagnostic) => diagnostic.message)
    .filter((m) => m !== "");
  if (messages.length > 0) return messages.join("\n");
  // A tool without a `structuredOutput` schema: its value is its text, on an error too.
  const value = result.structuredOutput;
  return Predicate.isString(value) && value !== "" ? value : "The tool failed";
};
