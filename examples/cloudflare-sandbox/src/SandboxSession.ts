/**
 * One Session with a sandbox: a Durable Object that owns a container (`Box`) and hosts the agent. Its `bridge`
 * method answers the container's requests, which the Worker forwards here.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as Bridge from "@effect-durable-harness/sandbox/Bridge";
import * as Sandbox from "@effect-durable-harness/sandbox/Sandbox";
import { SandboxError } from "@effect-durable-harness/sandbox/SandboxProvider";
import * as CloudflareSandbox from "@effect-durable-harness/sandbox-cloudflare/CloudflareSandbox";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ExampleHarness, defaultAgent } from "./agent.ts";
import { ModelsLive } from "./model.ts";
import type { SessionStatus } from "./protocol.ts";
import { statusOf } from "./status.ts";

/** The sandbox image: Python and a shell, started with no internet. */
export class Box extends Cloudflare.Container<Box>()("Box", {
  schedulingPolicy: "durable_object",
  context: `${import.meta.dirname}/../container`,
}) {}

export interface SandboxSessionMethods {
  readonly submit: (
    text: string,
  ) => Effect.Effect<{ readonly submissionId: number }, Host.AgentError>;
  readonly status: () => Effect.Effect<SessionStatus>;
  /** A request from the container, as the Worker decoded it. */
  readonly bridge: (
    request: Bridge.BridgeRequest,
  ) => Effect.Effect<Bridge.BridgeOk, Bridge.BridgeError>;
  /** Ends the conversation's work, the running command included. */
  readonly abort: () => Effect.Effect<void>;
  /** Deletes the Session, its container included. */
  readonly destroy: () => Effect.Effect<void, Host.AgentError | SandboxError>;
  /** Resets the object, as an eviction does. */
  readonly crash: () => Effect.Effect<void>;
}

export class SandboxSession extends Cloudflare.DurableObject<
  SandboxSession,
  SandboxSessionMethods
>()("SandboxSession", { errors: [...Host.errors, ...Bridge.errors, SandboxError] }) {}

export const SandboxSessionLive = SandboxSession.make(
  Effect.gen(function* () {
    // Isolate phase: bound here, so Alchemy attaches the container to the class.
    const box = yield* Box;
    const agent = yield* Host.agent(
      ExampleHarness.layer({ defaults: { agent: defaultAgent } }).pipe(
        Layer.provideMerge(CloudflareSandbox.layer(box)),
      ),
      { storage: { keepAliveMs: 5_000 } },
    );

    // @effect-diagnostics-next-line returnEffectInGen:off
    return Effect.gen(function* () {
      const host = yield* agent.start;
      const root = yield* host.harness.ensureRoot().pipe(Effect.orDie);
      const rpc = Host.agentRpc(host.harness);

      return host.methods<SandboxSessionMethods>({
        submit: (text) =>
          Effect.map(
            rpc.submit(root.id, { type: "input", content: text, whenBusy: "followUp" }),
            (submission) => ({ submissionId: submission.id }),
          ),
        status: () => statusOf(host.harness, host.session, root),
        bridge: (request) => Bridge.serve(request).pipe(Effect.provideContext(host.context)),
        abort: () => Effect.orDie(root.abort()),
        destroy: () => host.destroy(Sandbox.destroy),
        crash: () => host.abort("example: crash"),
      });
    });
  }),
).pipe(Layer.provide(ModelsLive));
