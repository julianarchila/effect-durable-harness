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

/** A request from a sandbox, as the host read it off HTTP. */
export interface BridgeRequest {
  /** The path, from `PATH_PREFIX` on. */
  readonly path: string;
  /** The bearer token, if any. */
  readonly token: string | undefined;
  readonly body: unknown;
}

/** The host's answer: an HTTP status and a JSON body. */
export interface BridgeResponse {
  readonly status: number;
  readonly body: Schema.Json;
}

const decodeMessage = Schema.decodeUnknownOption(BridgeMessage);
const decodeTaskId = Schema.decodeUnknownOption(TaskId);

/**
 * Answers a sandbox's request: checks the token, signals the call, and for a tool call waits for its reply, at
 * most `timeout`. Mount it on the host's `fetch` under `PATH_PREFIX`.
 */
export const serve = Effect.fn("Bridge.serve")(function* (
  request: BridgeRequest,
  options?: { readonly timeout?: number | undefined },
) {
  const harness = yield* Harness;
  const secret = yield* BridgeSecret;
  const [taskPart, key, ...rest] = request.path.slice(PATH_PREFIX.length + 1).split("/");
  const taskId = decodeTaskId(Number(taskPart));
  if (Option.isNone(taskId) || key === undefined || key === "" || rest.length > 0) {
    return reply(404, { error: "Not a bridge path" });
  }
  if (request.token === undefined || !(yield* secret.verify(taskId.value, request.token))) {
    return reply(401, { error: "Bad bridge token" });
  }
  const message = decodeMessage(request.body);
  if (Option.isNone(message)) return reply(400, { error: "Expected {_tag: Call|Exit}" });
  if ((message.value._tag === "Exit") !== (key === EXIT_KEY)) {
    return reply(400, { error: `Key ${key} does not match a ${message.value._tag}` });
  }

  const delivered = yield* harness
    .signal(taskId.value, BridgeSignal, key, message.value)
    .pipe(Effect.orDie);
  if (delivered === "closed" || delivered === "not_found") {
    return reply(410, { error: "The call that started this process has ended" });
  }
  if (delivered === "invalid") return reply(400, { error: "Invalid bridge message" });
  if (message.value._tag === "Exit") return reply(202, { ok: null });

  // `delivered` or `duplicate` (a retry): either way the reply arrives in the run's document.
  const answer = yield* Replies.changes(taskId.value).pipe(
    Stream.map((doc) => Option.flatMap(doc, (value) => Option.fromUndefinedOr(value.replies[key]))),
    Stream.filter(Option.isSome),
    Stream.map((found) => found.value),
    Stream.runHead,
    Effect.timeoutOption(options?.timeout ?? 5 * 60_000),
    Effect.map(Option.flatten),
    Effect.orDie,
  );
  if (Option.isNone(answer))
    return reply(504, { error: "No reply: the call ended or took too long" });
  return reply("error" in answer.value ? 422 : 200, answer.value);
});

const reply = (status: number, body: Schema.Json): BridgeResponse => ({ status, body });
