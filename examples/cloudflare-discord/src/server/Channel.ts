/**
 * One Discord channel (a server channel, a thread or a DM): a Durable Object whose root conversation is the
 * conversation in that channel. Everyone who talks to the bot there talks to the same agent, which sees who wrote.
 * Alchemy's modular class is the contract the Worker and the `Gateway` bind; `ChannelLive` is the implementation it
 * provides. The methods are written inline against the hand-written `ChannelMethods`.
 *
 * - `receive` takes a message the bot answers: in one commit it admits it under the message's ID, records the
 *   channel (and, in a ticket's thread, the ticket and its customer), and creates the `Reply` that posts the answer.
 *   The Gateway's replay of a message finds its submission and creates nothing.
 * - `inspect` and `crash` are for tests and a look by hand; `crash` resets the object only on a deployment with
 *   `DISCORD_DEBUG_ROUTES=true` (the tests and a scratch stage).
 * - The handlers, Discord's API and the models are provided outside the object, so they are built once per isolate.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import { OrdersLive } from "@effect-durable-harness/example-shop/Orders";
import { PaymentsLive } from "@effect-durable-harness/example-shop/Payments";
import { PoliciesLive } from "@effect-durable-harness/example-shop/Policies";
import { StaffLive } from "@effect-durable-harness/example-shop/Staff";
import { Ticket } from "@effect-durable-harness/example-shop/Support";
import type { ReadAfterWrite } from "@effect-durable-harness/core/SessionError";
import * as Tx from "@effect-durable-harness/core/Tx";
import type { RuntimeContext } from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Clock from "effect/Clock";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Stream from "effect/Stream";
import type { ChannelMessage, ReceiveResult } from "../protocol.ts";
import { DiscordHarness, DiscordModel, discordAgent } from "./agent/discord.ts";
import { DiscordHandlers } from "./agent/discord.live.ts";
import { ChannelState } from "./agent/documents.ts";
import { Reply } from "./agent/tasks/reply.ts";
import { DirectoryLive } from "./Directory.ts";
import { DiscordRestLive } from "./DiscordRest.ts";
import { ModelsLive } from "./models.ts";

const DiscordAgent = DiscordHarness.layer({
  defaults: {
    agent: Effect.map(Effect.service(DiscordModel), (model) => discordAgent(model.ref)),
  },
});

/** What `Channel.inspect` answers: the object's state, for the tests and a look by hand. */
export interface ChannelInspection {
  readonly now: number;
  readonly alarm: number | null;
  readonly tasks: ReadonlyArray<{
    readonly id: number;
    readonly kind: string;
    readonly state: string;
    readonly until: number | null;
  }>;
  readonly transcript: ReadonlyArray<string>;
  readonly channel: typeof ChannelState.definition.schema.Type | null;
  /** The shop's ticket: the customer the support tools act for. */
  readonly ticket: typeof Ticket.definition.schema.Type | null;
}

/** `Channel`'s methods: the contract the interactions Worker binds. */
export interface ChannelMethods {
  /** Takes a message the bot answers; a replayed one answers `duplicate` and creates nothing. */
  readonly receive: (
    message: ChannelMessage,
  ) => Effect.Effect<ReceiveResult, Host.AgentError | ReadAfterWrite>;
  /** Reads the native alarm, the one use of the engine's own state, which ties it to Cloudflare. */
  readonly inspect: () => Effect.Effect<ChannelInspection, Host.AgentError, RuntimeContext>;
  /** Resets the object, as an eviction does; only with `DISCORD_DEBUG_ROUTES=true`. */
  readonly crash: () => Effect.Effect<void>;
}

export class Channel extends Cloudflare.DurableObject<Channel, ChannelMethods>()("Channel", {
  errors: Host.errors,
}) {}

export const ChannelLive = Channel.make(
  Effect.gen(function* () {
    // Isolate phase. Read at init, so Alchemy binds them to the Worker. The tests shorten the keep-alive.
    const keepAliveMs = yield* Config.option(Config.Int("DISCORD_KEEP_ALIVE_MS")).pipe(
      Effect.orDie,
    );
    const allowCrash = yield* Config.Boolean("DISCORD_DEBUG_ROUTES").pipe(
      Config.withDefault(false),
      Effect.orDie,
    );
    const agent = yield* Host.agent(DiscordAgent, {
      storage: { keepAliveMs: Option.getOrUndefined(keepAliveMs) },
    });

    // Instance phase: Alchemy's two-phase constructor returns it.
    // @effect-diagnostics-next-line returnEffectInGen:off
    return Effect.gen(function* () {
      const host = yield* agent.start;
      const harness = host.harness;
      const session = host.session;
      const state = yield* Cloudflare.DurableObjectState;

      const receive = (message: ChannelMessage) =>
        Effect.gen(function* () {
          const root = yield* harness.ensureRoot();
          const requestId = `message:${message.messageId}`;
          return yield* root.commit(
            Effect.gen(function* () {
              const tx = yield* Tx.Tx;
              if (Option.isSome(yield* tx.submissionByRequest(root.id, requestId))) {
                return { status: "duplicate" } satisfies ReceiveResult;
              }
              const channel = yield* ChannelState.get(root.id);
              // A ticket's thread starts with what the ticket is about: the thread's conversation is new.
              const opensTicket = message.ticket !== null && channel.ticket === undefined;
              // The author goes into the text: the conversation is shared, and the model must tell people apart.
              const content =
                (opensTicket ? `[ticket opened about: ${message.ticket?.issue}]\n` : "") +
                `[${message.author}] ${message.content}`;
              // Admitted here, not by the task: a replay that arrives before the task runs finds it above.
              // `followUp`: a message that arrives while the agent answers another gets an answer of its own.
              yield* root.admit({ type: "input", content, requestId, whenBusy: "followUp" });
              channel.channelId = message.channelId;
              if (message.guildId !== null) channel.guildId = message.guildId;
              if (message.ticket !== null && opensTicket) {
                channel.ticket = { issue: message.ticket.issue };
                const ticket = yield* Ticket.get(root.id);
                ticket.ticketId ??= message.channelId;
                if (message.ticket.customerId !== null)
                  ticket.customerId ??= message.ticket.customerId;
              }
              yield* Reply.create(
                {
                  messageId: message.messageId,
                  channelId: message.channelId,
                  requestId,
                  content,
                },
                { ownership: { kind: "conversation" }, background: true },
              );
              return { status: "accepted" } satisfies ReceiveResult;
            }),
          );
        });

      const inspect = () =>
        Effect.gen(function* () {
          const root = yield* harness.ensureRoot();
          const inspection = yield* harness.inspect;
          const entries = yield* Stream.runCollect(root.entries({ order: "ascending" }));
          return {
            now: yield* Clock.currentTimeMillis,
            alarm: yield* state.storage.getAlarm(),
            tasks: inspection.tasks.map((task) => ({
              id: task.record.id,
              kind: task.record.kind,
              state: task.state.kind,
              until: task.state.kind === "sleeping" ? (task.state.until ?? null) : null,
            })),
            transcript: entries.flatMap((entry) =>
              (entry.model ?? []).flatMap((message) =>
                message.role === "user" || message.role === "assistant"
                  ? [`${message.role}: ${textOf(message.content)}`]
                  : message.role === "toolResult"
                    ? [`tool ${message.toolName}: ${textOf(message.content)}`]
                    : [],
              ),
            ),
            channel: Option.getOrNull(yield* session.snapshot(ChannelState, root.id)),
            ticket: Option.getOrNull(yield* session.snapshot(Ticket, root.id)),
          };
        });

      return host.methods<ChannelMethods>({
        receive,
        inspect,
        crash: () => (allowCrash ? host.abort("discord: crash (test)") : Effect.void),
      });
    });
  }),
).pipe(
  Layer.provide(DiscordHandlers),
  Layer.provide(
    Layer.mergeAll(
      DiscordRestLive,
      DirectoryLive,
      OrdersLive,
      PaymentsLive,
      PoliciesLive,
      StaffLive,
      ModelsLive,
    ),
  ),
);

const textOf = (
  content: string | ReadonlyArray<{ readonly type: string; readonly text?: string }>,
): string =>
  Predicate.isString(content)
    ? content
    : content.map((part) => (part.type === "text" ? (part.text ?? "") : "")).join("");
