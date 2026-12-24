/**
 * One chat session: a Durable Object holding every conversation of the session. Alchemy's
 * modular class is the contract the API Worker binds; `SessionLive` is the implementation it provides. The
 * chat itself (agent, socket, methods) is `chatSession.ts`, which `examples/rivet-chat` shares; here it also has a
 * container (`agent/office.ts`) and the session's files in R2 (`Uploads`), which the API Worker reads and writes
 * without waking the object (`Api.ts`).
 *
 * The handlers and the models are provided outside the object, so they are built once per isolate, at init.
 *
 * The object traces into Cloudflare's Agents dashboard (Observability → Agent traces): its runs, model requests and
 * tool calls, with the conversation's messages, over an `otlp` binding on the Worker (`AgentTraces`).
 */
import * as AgentTraces from "@effect-durable-harness/cloudflare/AgentTraces";
import * as CloudflareSandbox from "@effect-durable-harness/cloudflare/CloudflareSandbox";
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as R2FileStore from "@effect-durable-harness/cloudflare/R2FileStore";
import * as FileStore from "@effect-durable-harness/files/FileStore";
import * as Sandbox from "@effect-durable-harness/sandbox/Sandbox";
import * as Telemetry from "@effect-durable-harness/core/Telemetry";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import { type Invoice, MAX_FILE_BYTES } from "../protocol.ts";
import { ChatModel } from "./agent/chat.ts";
import { ChatLive } from "./agent/chat.live.ts";
import { OfficeAgent } from "./agent/office.ts";
import { InvoicesDoc } from "./agent/tools/billing.ts";
import { type SessionMethods, chatSocketOptions, sessionMethods } from "./chatSession.ts";
import { ModelsLive } from "./models.ts";

/** The sandbox image: Python with pandas, started with no internet. */
export class Box extends Cloudflare.Container<Box>()("Box", {
  schedulingPolicy: "durable_object",
  context: `${import.meta.dirname}/../../container`,
}) {}

/** Every session's files: each keeps its own under its object's id (`R2FileStore`). */
export const Uploads = Cloudflare.R2.Bucket("Uploads");

/** What the store takes, here and in the API Worker. */
export const fileStoreOptions = { maxBytes: MAX_FILE_BYTES };

export interface OfficeSessionMethods extends SessionMethods, CloudflareSandbox.Methods {
  readonly invoices: () => Effect.Effect<ReadonlyArray<Invoice>>;
  /** Deletes the session, its container and its files included. */
  readonly destroy: () => Effect.Effect<
    void,
    Host.AgentError | Sandbox.SandboxError | FileStore.FileStoreError
  >;
}

export class Session extends Cloudflare.DurableObject<Session, OfficeSessionMethods>()("Session", {
  errors: [...Host.errors, ...CloudflareSandbox.errors],
}) {}

export const SessionLive = Session.make(
  Effect.gen(function* () {
    // How far ahead the alarm stays while there is active work; the tests shorten it to recover quickly. Read at
    // init, so Alchemy binds it to the Worker.
    const keepAliveMs = yield* Config.option(Config.Int("CHAT_KEEP_ALIVE_MS")).pipe(Effect.orDie);
    const box = yield* Box;
    const uploads = yield* Cloudflare.R2.ReadWriteBucket(Uploads);
    const model = yield* ChatModel;
    const agent = yield* Host.agent(
      OfficeAgent.pipe(
        Layer.provideMerge(CloudflareSandbox.layer(box)),
        Layer.provideMerge(R2FileStore.layer(uploads, fileStoreOptions)),
      ),
      {
        storage: { keepAliveMs: Option.getOrUndefined(keepAliveMs) },
        // A prompt names its files by ID; the references are read from the session's own store.
        socket: Host.socket({
          ...chatSocketOptions,
          files: (_member, ids) => FileStore.resolve(ids),
        }),
        telemetry: yield* AgentTraces.telemetry(),
      },
    );
    // @effect-diagnostics-next-line returnEffectInGen:off
    return Effect.gen(function* () {
      const host = yield* agent.start;
      const chat = yield* sessionMethods(host, model);
      return host.methods<OfficeSessionMethods>({
        ...chat,
        ...CloudflareSandbox.methods(host),
        invoices: () =>
          host.session
            .snapshot(InvoicesDoc)
            .pipe(
              Effect.map(Option.match({ onNone: () => [], onSome: (doc) => doc.invoices })),
              Effect.orDie,
            ),
        destroy: () => host.destroy(Effect.andThen(Sandbox.destroy, FileStore.destroy)),
      });
    });
  }),
).pipe(
  Layer.provide(ChatLive),
  Layer.provide(ModelsLive),
  Layer.provide(Cloudflare.R2.ReadWriteBucketBinding),
  // The GenAI spans' agent name, and the conversation's messages and tool calls on them.
  Layer.provide(Telemetry.layerGenAI({ agentName: "chat", captureContent: true })),
);
