/**
 * One chat session: a Durable Object holding every conversation of the session. Alchemy's
 * modular class is the contract the API Worker binds; `SessionLive` is the implementation it provides. The
 * chat itself (agent, socket, methods) is `chatSession.ts`, which `examples/rivet-chat` shares; here it also has a
 * container (`agent/office.ts`), whose files and invoices the methods below serve.
 *
 * The handlers and the models are provided outside the object, so they are built once per isolate, at init.
 *
 * The object traces into Cloudflare's Agents dashboard (Observability → Agent traces): its runs, model requests and
 * tool calls, with the conversation's messages, over an `otlp` binding on the Worker (`AgentTraces`).
 */
import * as AgentTraces from "@effect-durable-harness/cloudflare/AgentTraces";
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as Bridge from "@effect-durable-harness/sandbox/Bridge";
import { SandboxError, destroyAll, forConversation } from "@effect-durable-harness/sandbox/Sandbox";
import * as CloudflareSandbox from "@effect-durable-harness/sandbox-cloudflare/CloudflareSandbox";
import * as Telemetry from "@effect-durable-harness/core/Telemetry";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { type FileInfo, FILES_DIR, type Invoice } from "../protocol.ts";
import { ChatModel } from "./agent/chat.ts";
import { ChatLive } from "./agent/chat.live.ts";
import { OfficeAgent } from "./agent/office.ts";
import { InvoicesDoc } from "./agent/tools/billing.ts";
import { type SessionMethods, chatSocket, sessionMethods } from "./chatSession.ts";
import { ModelsLive } from "./models.ts";

/** The sandbox image: Python with pandas, started with no internet. */
export class Box extends Cloudflare.Container<Box>()("Box", {
  schedulingPolicy: "durable_object",
  context: `${import.meta.dirname}/../../container`,
}) {}

export interface OfficeSessionMethods extends SessionMethods {
  /** A request from the container, as the Worker decoded it. */
  readonly bridge: (
    request: Bridge.BridgeRequest,
  ) => Effect.Effect<Bridge.BridgeOk, Bridge.BridgeError>;
  /** The files directly in `FILES_DIR`. */
  readonly files: () => Effect.Effect<ReadonlyArray<FileInfo>, SandboxError>;
  readonly readFile: (name: string) => Effect.Effect<Uint8Array | null, SandboxError>;
  readonly writeFile: (name: string, content: Uint8Array) => Effect.Effect<void, SandboxError>;
  readonly invoices: () => Effect.Effect<ReadonlyArray<Invoice>>;
  /** Deletes the session, its container included. */
  readonly destroy: () => Effect.Effect<void, Host.AgentError | SandboxError>;
}

export class Session extends Cloudflare.DurableObject<Session, OfficeSessionMethods>()("Session", {
  errors: [...Host.errors, ...Bridge.errors, SandboxError],
}) {}

/** The files directly in `FILES_DIR`: a size, a space and a name per line. */
const LIST = `find ${FILES_DIR} -maxdepth 1 -type f ! -name '.*' -printf '%s %f\\n' | sort -k2`;

export const SessionLive = Session.make(
  Effect.gen(function* () {
    // How far ahead the alarm stays while there is active work; the tests shorten it to recover quickly. Read at
    // init, so Alchemy binds it to the Worker.
    const keepAliveMs = yield* Config.option(Config.Int("CHAT_KEEP_ALIVE_MS")).pipe(Effect.orDie);
    const box = yield* Box;
    const model = yield* ChatModel;
    const agent = yield* Host.agent(
      OfficeAgent.pipe(Layer.provideMerge(CloudflareSandbox.layer(box))),
      {
        storage: { keepAliveMs: Option.getOrUndefined(keepAliveMs) },
        socket: chatSocket,
        telemetry: yield* AgentTraces.telemetry(),
      },
    );
    // @effect-diagnostics-next-line returnEffectInGen:off
    return Effect.gen(function* () {
      const host = yield* agent.start;
      const chat = yield* sessionMethods(host, model);
      const root = yield* host.harness.ensureRoot().pipe(Effect.orDie);
      // The session has one container, whichever conversation asks for it.
      const sandbox = forConversation(root.id).pipe(
        Effect.catchIf((error) => !Schema.is(SandboxError)(error), Effect.die),
        Effect.provideContext(host.context),
      );
      return host.methods<OfficeSessionMethods>({
        ...chat,
        bridge: (request) => Bridge.serve(request).pipe(Effect.provideContext(host.context)),
        files: () =>
          Effect.gen(function* () {
            const { stdout } = yield* Effect.flatMap(sandbox, (box) => box.exec(LIST));
            return stdout.split("\n").flatMap((line) => {
              const at = line.indexOf(" ");
              return at < 0 ? [] : [{ size: Number(line.slice(0, at)), name: line.slice(at + 1) }];
            });
          }),
        readFile: (name) =>
          Effect.flatMap(sandbox, (box) => box.readFile(`${FILES_DIR}/${name}`)).pipe(
            Effect.map(Option.getOrNull),
          ),
        writeFile: (name, content) =>
          Effect.flatMap(sandbox, (box) => box.writeFile(`${FILES_DIR}/${name}`, content)),
        invoices: () =>
          host.session
            .snapshot(InvoicesDoc)
            .pipe(
              Effect.map(Option.match({ onNone: () => [], onSome: (doc) => doc.invoices })),
              Effect.orDie,
            ),
        destroy: () => host.destroy(destroyAll),
      });
    });
  }),
).pipe(
  Layer.provide(ChatLive),
  Layer.provide(ModelsLive),
  // The GenAI spans' agent name, and the conversation's messages and tool calls on them.
  Layer.provide(Telemetry.layerGenAI({ agentName: "chat", captureContent: true })),
);
