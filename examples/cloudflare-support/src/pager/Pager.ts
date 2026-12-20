/**
 * The pager: a third Worker that consumes the `Pages` queue, delivers each page to whoever is on call (here, a log
 * line, where a real pager calls an SMS provider) and marks its escalation delivered in the shop's database. It knows
 * nothing of effect-durable-harness.
 *
 * A queue delivers at least once: marking an escalation delivered is idempotent. Each delivery continues the trace
 * its sender named in the message (`traceparent`), so a ticket's escalation, the durable task that paged and the
 * delivery are one trace.
 */
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Headers from "effect/http/Headers";
import * as HttpTraceContext from "effect/http/HttpTraceContext";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import { Pages, ShopDb } from "../infra.ts";
import { Page } from "../protocol.ts";
import { WorkerTelemetry } from "../telemetry.ts";

const decodePage = Schema.decodeUnknownEffect(Page);

export class Pager extends Cloudflare.Worker<Pager, {}>()("Pager") {}

export default Pager.make(
  { main: import.meta.url },
  Effect.gen(function* () {
    const db = yield* Cloudflare.D1.QueryDatabase(ShopDb);
    const pages = yield* Pages;

    /** Delivers one page, under its sender's span when the message names one. */
    const deliver = (page: Page) => {
      const delivered = Effect.gen(function* () {
        yield* Effect.logInfo(`paged ${page.paged} for ticket ${page.ticketId}: ${page.reason}`);
        yield* db
          .prepare("UPDATE escalations SET delivered_at = ? WHERE key = ? AND delivered_at IS NULL")
          .bind(yield* Clock.currentTimeMillis, page.key)
          .run();
      }).pipe(
        Effect.withSpan("Pager.deliver", {
          kind: "consumer",
          attributes: {
            "messaging.system": "cloudflare_queues",
            "messaging.destination.name": "Pages",
            "pager.ticket_id": page.ticketId,
          },
        }),
      );
      const parent = HttpTraceContext.fromHeaders(
        Headers.fromRecordUnsafe({ traceparent: page.traceparent }),
      );
      return Option.isSome(parent) ? Effect.withParentSpan(delivered, parent.value) : delivered;
    };

    yield* Cloudflare.Queues.consumeQueueMessages(pages, { batchSize: 10 }, (messages) =>
      Stream.runForEach(messages, (message) =>
        decodePage(message.body).pipe(Effect.flatMap(deliver)),
      ),
    );
    return { fetch: HttpServerResponse.json({ ok: true }) };
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        Cloudflare.D1.QueryDatabaseBinding,
        Cloudflare.Queues.EventSourceLive,
        WorkerTelemetry("pager"),
      ),
    ),
  ),
);
