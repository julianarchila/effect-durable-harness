/**
 * Which threads are tickets, in KV. The `Gateway` reads it for every message in a channel the bot is not mentioned
 * in, to answer every message of a ticket's thread; the `OpenTicket` task writes a ticket before it starts the
 * ticket's thread, so the thread never exists without its record.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { TicketRecord } from "../protocol.ts";

/** The bot's own KV namespace: its tickets. */
export const DiscordDirectory = Cloudflare.KV.Namespace("DiscordDirectory");

const TicketJson = Schema.fromJsonString(TicketRecord);
const decodeTicket = Schema.decodeUnknownOption(TicketJson);
const encodeTicket = Schema.encodeEffect(TicketJson);

export class Directory extends Context.Service<
  Directory,
  {
    /** Records the ticket a thread is; writing the same record again is harmless. */
    readonly recordTicket: (threadId: string, ticket: TicketRecord) => Effect.Effect<void>;
    /** The ticket a thread is; `None` for any other channel. */
    readonly ticketOf: (threadId: string) => Effect.Effect<Option.Option<TicketRecord>>;
  }
>()("@effect-durable-harness/example-cloudflare-discord/server/Directory") {}

export const DirectoryLive = Layer.effect(
  Directory,
  Effect.gen(function* () {
    const kv = yield* Cloudflare.KV.ReadWriteNamespace(DiscordDirectory);
    // A read that fails reads as absent: the message is then not answered, and the user can write again.
    const read = (key: string) =>
      Host.withRuntimeContext(kv.get(key)).pipe(
        Effect.map(Option.fromNullishOr),
        Effect.orElseSucceed(() => Option.none<string>()),
      );
    return Directory.of({
      recordTicket: (threadId, ticket) =>
        encodeTicket(ticket).pipe(
          Effect.flatMap((value) => Host.withRuntimeContext(kv.put(`ticket:${threadId}`, value))),
          Effect.orDie,
        ),
      ticketOf: (threadId) => Effect.map(read(`ticket:${threadId}`), Option.flatMap(decodeTicket)),
    });
  }),
).pipe(Layer.provide(Cloudflare.KV.ReadWriteNamespaceBinding));
