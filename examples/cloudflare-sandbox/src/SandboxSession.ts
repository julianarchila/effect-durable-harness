/**
 * One Session with a sandbox: a Durable Object that owns a container (`Box`) and hosts the agent. Its `bridge`
 * method answers the container's intercepted requests, routed here by the Worker.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import { ToolResultEntry } from "@effect-durable-harness/core/Entry";
import { Harness } from "@effect-durable-harness/core/Harness";
import { Session } from "@effect-durable-harness/core/Session";
import * as Bridge from "@effect-durable-harness/sandbox/Bridge";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import type * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { defaultAgent, ModelsLive, Notes, ExampleHarness, variantConfig } from "./agent.ts";
import * as CloudflareSandbox from "@effect-durable-harness/sandbox-cloudflare/CloudflareSandbox";

/** The sandbox image: Python and a shell, started with no internet. */
export class Box extends Cloudflare.Container<Box>()("Box", {
  schedulingPolicy: "durable_object",
  context: `${import.meta.dirname}/../container`,
}) {}

export interface SessionStatus {
  /** Each tool result's text, oldest first. */
  readonly results: ReadonlyArray<{
    readonly text: string;
    readonly isError: boolean;
    readonly details: Schema.Json;
  }>;
  readonly notes: ReadonlyArray<{ readonly key: string; readonly text: string }>;
  readonly tasks: ReadonlyArray<{ readonly kind: string; readonly state: string }>;
  /** Every model message, oldest first: what the model said, the calls it made and what they cost. */
  readonly transcript: ReadonlyArray<TranscriptEntry>;
}

export interface TranscriptEntry {
  readonly role: string;
  readonly text: string;
  readonly toolCalls?:
    | ReadonlyArray<{ readonly name: string; readonly arguments: Schema.Json }>
    | undefined;
  readonly isError?: boolean | undefined;
  readonly usage?:
    | { readonly input: number; readonly output: number; readonly cost: number }
    | undefined;
}

export interface SandboxSessionMethods {
  readonly submit: (
    text: string,
  ) => Effect.Effect<{ readonly submissionId: number }, Host.AgentError>;
  readonly status: () => Effect.Effect<SessionStatus, Host.AgentError>;
  /** A request from the container, as the Worker read it off HTTP. */
  readonly bridge: (
    path: string,
    token: string | null,
    body: Schema.Json,
  ) => Effect.Effect<Bridge.BridgeResponse>;
  /** Resets the object, as an eviction does. */
  readonly crash: () => Effect.Effect<void>;
}

export class SandboxSession extends Cloudflare.DurableObject<
  SandboxSession,
  SandboxSessionMethods
>()("SandboxSession", { errors: Host.errors }) {}

export const SandboxSessionLive = SandboxSession.make(
  Effect.gen(function* () {
    // Isolate phase: bound here, so Alchemy attaches the container and the secret to the class and the Worker.
    const box = yield* Box;
    const secret = yield* Config.Redacted("SANDBOX_BRIDGE_SECRET").pipe(Effect.orDie);
    const variant = yield* variantConfig.pipe(Effect.orDie);
    const SecretLive = Bridge.layerSecret(secret);
    const agent = yield* Host.agent(
      ExampleHarness.layer({
        defaults: {
          agent: defaultAgent(variant),
        },
      }).pipe(Layer.provide(CloudflareSandbox.layer(box)), Layer.provideMerge(SecretLive)),
      { storage: { keepAliveMs: 5_000 } },
    );

    // @effect-diagnostics-next-line returnEffectInGen:off
    return Effect.gen(function* () {
      const host = yield* agent.start;
      const root = yield* host.harness.ensureRoot().pipe(Effect.orDie);
      const rpc = Host.agentRpc(host.harness);
      const bridgeSecret = yield* Effect.provide(Effect.service(Bridge.BridgeSecret), SecretLive);

      return host.methods<SandboxSessionMethods>({
        submit: (text) =>
          Effect.map(
            rpc.submit(root.id, { type: "input", content: text, whenBusy: "followUp" }),
            (submission) => ({
              submissionId: submission.id,
            }),
          ),
        status: () =>
          Effect.gen(function* () {
            const entries = yield* Stream.runCollect(root.entries({ order: "ascending" })).pipe(
              Effect.orDie,
            );
            const inspection = yield* host.harness.inspect.pipe(Effect.orDie);
            const notes = yield* host.session.snapshot(Notes).pipe(Effect.orDie);
            return {
              results: Array.from(entries).flatMap((entry) => {
                const message = entry.model?.[0];
                if (!ToolResultEntry.is(entry) || message?.role !== "toolResult") return [];
                const text = Predicate.isString(message.content)
                  ? message.content
                  : message.content
                      .flatMap((part) => (part.type === "text" ? [part.text] : []))
                      .join("\n");
                return [
                  {
                    text,
                    isError: message.isError,
                    // SAFETY: a stored result's details are JSON.
                    details: (message.details ?? null) as Schema.Json,
                  },
                ];
              }),
              notes: Option.match(notes, { onNone: () => [], onSome: (doc) => doc.notes }),
              transcript: Array.from(entries).flatMap((entry) =>
                (entry.model ?? []).flatMap((message): Array<TranscriptEntry> => {
                  if (message.role === "system") return [];
                  const parts = Predicate.isString(message.content) ? [] : message.content;
                  const text = Predicate.isString(message.content)
                    ? message.content
                    : parts.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n");
                  if (message.role === "assistant") {
                    return [
                      {
                        role: "assistant",
                        text,
                        toolCalls: message.content.flatMap((part) =>
                          part.type === "toolCall"
                            ? [{ name: part.name, arguments: part.arguments }]
                            : [],
                        ),
                        usage: {
                          input: message.usage.input,
                          output: message.usage.output,
                          cost: message.usage.cost.total,
                        },
                      },
                    ];
                  }
                  if (message.role === "toolResult")
                    return [{ role: "toolResult", text, isError: message.isError }];
                  return [{ role: message.role, text }];
                }),
              ),
              tasks: inspection.tasks.map((task) => ({
                kind: task.record.kind,
                state: task.state.kind,
              })),
            };
          }),
        bridge: (path, token, body) =>
          Bridge.serve({ path, token: token ?? undefined, body }).pipe(
            Effect.provideService(Harness, host.harness),
            Effect.provideService(Session, host.session),
            Effect.provideService(Bridge.BridgeSecret, bridgeSecret),
            Effect.orDie,
          ),
        crash: () => host.abort("example: crash"),
      });
    });
  }),
).pipe(Layer.provide(ModelsLive));
