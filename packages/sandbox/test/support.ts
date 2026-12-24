// A Harness over one in-memory storage that outlives it, with a fake model scripted per user message, so a test can
// close a Harness and open another over the same storage, as a host does after a restart or a deploy.
import { AgentStorage } from "@effect-durable-harness/core/AgentStorage";
import { ToolResultEntry } from "@effect-durable-harness/core/Entry";
import type * as Extension from "@effect-durable-harness/core/Extension";
import * as Harness from "@effect-durable-harness/core/Harness";
import type { Message, ToolResultMessage } from "@effect-durable-harness/core/Message";
import * as MemoryAgentStorage from "@effect-durable-harness/core/MemoryAgentStorage";
import type { Report } from "@effect-durable-harness/core/Report";
import { Session } from "@effect-durable-harness/core/Session";
import * as FauxModel from "@effect-durable-harness/core/testing/FauxModel";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import type * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Bridge from "../src/Bridge.ts";
import type { SandboxProvider } from "../src/SandboxProvider.ts";

export const FAUX = { provider: "faux", modelId: "faux-1" } as const;

/** The fake model: for a user text in `calls`, a call of that tool with those arguments; then the result as text. */
export const scriptedModel = (calls: Record<string, { tool: string; args: Schema.JsonObject }>) => {
  const faux = FauxModel.make();
  const respond: FauxModel.FauxResponseFactory = (request) =>
    Effect.sync(() => {
      faux.appendResponses([respond]);
      const last = request.messages.findLast((message) => message.role !== "system");
      if (last?.role === "toolResult") return FauxModel.text(`result: ${textOf(last)}`);
      const call = calls[textOf(last)];
      return call === undefined
        ? FauxModel.text("no call")
        : FauxModel.toolCall(call.tool, call.args);
    });
  faux.setResponses([respond]);
  return faux;
};

export const textOf = (message: Message | undefined): string => {
  if (message === undefined || message.role === "system") return "";
  if (Predicate.isString(message.content)) return message.content;
  return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n");
};

export const storage = Effect.gen(function* () {
  const context = yield* Layer.build(MemoryAgentStorage.layer);
  return Context.get(context, AgentStorage);
});

export const SecretLive = Bridge.layerSecret(Redacted.make("test-secret"));

/**
 * A Harness over `store` with the sandbox provider, and the host's bridge bound to it, as the host's `fetch`
 * would serve it.
 */
export const open = (
  store: AgentStorage["Service"],
  faux: FauxModel.FauxModel,
  extensions: ReadonlyArray<Extension.Any>,
  provider: Layer.Layer<SandboxProvider>,
) =>
  Effect.gen(function* () {
    const reports: Array<Report> = [];
    const scope = yield* Scope.make();
    const context = yield* Layer.buildWithScope(
      Harness.layer({
        extensions,
        onReport: (report) => Effect.sync(() => void reports.push(report)),
      }).pipe(
        Layer.provideMerge(SecretLive),
        Layer.provide(provider),
        Layer.provide(faux.layer),
        Layer.provide(Layer.succeed(AgentStorage, store)),
      ),
      scope,
    );
    const harness = Context.get(context, Harness.Harness);
    const root = yield* harness.ensureRoot({ agent: { model: FAUX } });
    const serve = (request: Bridge.BridgeRequest) =>
      Bridge.serve(request, { timeout: 5_000 }).pipe(
        Effect.provideService(Harness.Harness, harness),
        Effect.provideService(Session, Context.get(context, Session)),
        Effect.provideService(Bridge.BridgeSecret, Context.get(context, Bridge.BridgeSecret)),
      );
    return { context, harness, root, reports, serve, close: Scope.close(scope, Exit.void) };
  });

export const toolResults = (conversation: Harness.Conversation) =>
  Stream.runCollect(conversation.entries({ order: "ascending" })).pipe(
    Effect.map((entries) =>
      Array.from(entries).flatMap((entry): Array<ToolResultMessage> => {
        const message = entry.model?.[0];
        return ToolResultEntry.is(entry) && message?.role === "toolResult" ? [message] : [];
      }),
    ),
  );

/** Polls `check` every 10 ms of real time, up to `ms`. */
export const waitFor = <E, R>(check: Effect.Effect<boolean, E, R>, ms = 5000) =>
  Effect.gen(function* () {
    for (let waited = 0; waited < ms; waited += 10) {
      if (yield* check) return;
      yield* Effect.sleep("10 millis");
    }
    return yield* Effect.die(new Error("Condition was not reached"));
  });
