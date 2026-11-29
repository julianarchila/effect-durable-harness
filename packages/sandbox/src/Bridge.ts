/**
 * The bridge: how a process inside a sandbox reaches the harness while the tool call that started it is parked.
 *
 * A request from the sandbox becomes a signal to that call's task (`BridgeSignal`), under a key the process
 * chose (`c<seq>` for a tool call, `exit` when it ends). The signal wakes the parked call, which runs the tool as a
 * keyed nested call (`executeTool`), so hooks, policies, the transcript and the live view see it, and writes the
 * reply into its `Replies` document. The host answers the HTTP request from that document.
 *
 * A retried request delivers a duplicate signal and gets the same reply. The token is worth one call: it names the
 * call's task, and once the call ends its signals are refused.
 */
import { Harness } from "@effect-durable-harness/core/Harness";
import * as Doc from "@effect-durable-harness/core/Doc";
import { TaskId } from "@effect-durable-harness/core/Ids";
import * as Signal from "@effect-durable-harness/core/Signal";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import { Base64Url } from "effect/encoding";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

/** The path under the provider's `bridgeUrl` a process posts to: `<prefix>/<taskId>/<key>`. */
export const PATH_PREFIX = "/__harness/bridge";

/** What a process sends. */
export const BridgeMessage = Schema.Union([
  Schema.TaggedStruct("Call", {
    tool: Schema.String,
    args: Schema.Record(Schema.String, Schema.Json),
  }),
  Schema.TaggedStruct("Exit", { exitCode: Schema.Number }),
]);
export type BridgeMessage = typeof BridgeMessage.Type;

export const BridgeSignal = Signal.make("sandbox.bridge", { version: 1, schema: BridgeMessage });

/** The key a process uses for its `seq`th tool call, and for its exit. */
export const callKey = (seq: number): string => `c${seq}`;
export const EXIT_KEY = "exit";

/** The answer to one tool call. */
export const Reply = Schema.Union([
  Schema.Struct({ ok: Schema.Json }),
  Schema.Struct({ error: Schema.String }),
]);
export type Reply = typeof Reply.Type;

/**
 * The replies of one run, by key. Created before the process starts, so the host can watch it; retired with the
 * call's task, which ends the host's watches.
 */
export const Replies = Doc.make("sandbox.bridge.replies", {
  version: 1,
  scope: "task",
  schema: Schema.Struct({ replies: Schema.Record(Schema.String, Reply) }),
  initial: () => ({ replies: {} }),
  checkpointWhen: () => false,
});

/** Signs and checks bridge tokens: an HMAC of the call's task id. */
export class BridgeSecret extends Context.Service<
  BridgeSecret,
  {
    readonly sign: (taskId: TaskId) => Effect.Effect<string>;
    readonly verify: (taskId: TaskId, token: string) => Effect.Effect<boolean>;
  }
>()("@effect-durable-harness/sandbox/Bridge/BridgeSecret") {}

/** What a token signs: the call's task id, under the bridge's own prefix. */
const payload = (taskId: TaskId) => new TextEncoder().encode(`sandbox.bridge:${taskId}`);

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

/** The path parameters of a bridge request: `<PATH_PREFIX>/<taskId>/<key>`. */
export const BridgeParams = Schema.Struct({ taskId: TaskId, key: Schema.String });

/** The bridge's request headers: the token, as `Bearer <token>`. */
export const BridgeHeaders = Schema.Struct({ authorization: Schema.String });

/** What a tool call answers: the tool's value; `null` for an exit. */
export const BridgeOk = Schema.Struct({ ok: Schema.Json });
export type BridgeOk = typeof BridgeOk.Type;

/** The token is missing or does not sign this call's task. */
export class BridgeUnauthorized extends Schema.TaggedError<BridgeUnauthorized>()(
  "BridgeUnauthorized",
  { message: Schema.String },
  { httpApiStatus: 401 },
) {}

/** The message does not fit its key, or the call refused it. */
export class BridgeInvalid extends Schema.TaggedError<BridgeInvalid>()(
  "BridgeInvalid",
  { message: Schema.String },
  { httpApiStatus: 400 },
) {}

/** The call that started the process has ended: its signals are refused. */
export class BridgeCallEnded extends Schema.TaggedError<BridgeCallEnded>()(
  "BridgeCallEnded",
  { message: Schema.String },
  { httpApiStatus: 410 },
) {}

/** The tool ran and failed, or the process may not call it. */
export class BridgeToolFailed extends Schema.TaggedError<BridgeToolFailed>()(
  "BridgeToolFailed",
  { message: Schema.String },
  { httpApiStatus: 422 },
) {}

/** No reply in time: the process retries with the same key and gets the reply once it is there. */
export class BridgeTimedOut extends Schema.TaggedError<BridgeTimedOut>()(
  "BridgeTimedOut",
  { message: Schema.String },
  { httpApiStatus: 504 },
) {}

/** Every failure of `serve`, as an endpoint's `error` and an RPC boundary's `errors` list them. */
export const errors = [
  BridgeUnauthorized,
  BridgeInvalid,
  BridgeCallEnded,
  BridgeToolFailed,
  BridgeTimedOut,
] as const;
export type BridgeError = InstanceType<(typeof errors)[number]>;

/** One request from a sandbox, as the host decoded it. */
export interface BridgeRequest {
  readonly taskId: TaskId;
  readonly key: string;
  /** The `authorization` header. */
  readonly authorization: string;
  readonly message: BridgeMessage;
}

/**
 * Answers a sandbox's request: checks the token, signals the call, and for a tool call waits for its reply, at
 * most `timeout`.
 */
export const serve = Effect.fn("Bridge.serve")(function* (
  request: BridgeRequest,
  options?: { readonly timeout?: number | undefined },
) {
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

  const delivered = yield* harness.signal(taskId, BridgeSignal, key, message).pipe(Effect.orDie);
  if (delivered === "closed" || delivered === "not_found") {
    return yield* new BridgeCallEnded({ message: "The call that started this process has ended" });
  }
  if (delivered === "invalid")
    return yield* new BridgeInvalid({ message: "Invalid bridge message" });
  if (message._tag === "Exit") return { ok: null };

  // `delivered` or `duplicate` (a retry): either way the reply arrives in the run's document.
  const answer = yield* Replies.changes(taskId).pipe(
    Stream.map((doc) => Option.flatMap(doc, (value) => Option.fromUndefinedOr(value.replies[key]))),
    Stream.filter(Option.isSome),
    Stream.map((found) => found.value),
    Stream.runHead,
    Effect.timeoutOption(options?.timeout ?? 5 * 60_000),
    Effect.map(Option.flatten),
    Effect.orDie,
  );
  if (Option.isNone(answer)) {
    return yield* new BridgeTimedOut({ message: "No reply: the call ended or took too long" });
  }
  if ("error" in answer.value) return yield* new BridgeToolFailed({ message: answer.value.error });
  return answer.value;
});
