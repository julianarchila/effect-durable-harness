/**
 * Refund receipts in R2 (`Receipts`), for the shop's bookkeeping: one JSON object per refund, `<ticket>/<refund>.json`,
 * so a retried call overwrites its own receipt. R2 calls have no spans of their own; `store` and `list` are spans, so
 * a trace shows the write under its tool call.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { Receipts as ReceiptsBucket } from "../../infra.ts";

export const Receipt = Schema.Struct({
  ticketId: Schema.String,
  orderId: Schema.String,
  refundId: Schema.String,
  amountCents: Schema.Number,
  callId: Schema.String,
});
export type Receipt = typeof Receipt.Type;

const encodeReceipt = Schema.encodeEffect(Schema.fromJsonString(Receipt));

export class Receipts extends Context.Service<
  Receipts,
  {
    /** Stores the receipt and answers its key. A receipt that fails to store is logged: the refund stands. */
    readonly store: (receipt: Receipt) => Effect.Effect<string>;
    /** The keys of the ticket's receipts. */
    readonly list: (ticketId: string) => Effect.Effect<ReadonlyArray<string>>;
  }
>()("@effect-durable-harness/example-cloudflare-support/server/services/Receipts") {}

export const ReceiptsLive = Layer.effect(
  Receipts,
  Effect.gen(function* () {
    const bucket = yield* Cloudflare.R2.ReadWriteBucket(ReceiptsBucket);
    return Receipts.of({
      store: (receipt) => {
        const key = `${receipt.ticketId}/${receipt.refundId}.json`;
        return Effect.flatMap(encodeReceipt(receipt), (body) =>
          Host.withRuntimeContext(
            bucket.put(key, body, { httpMetadata: { contentType: "application/json" } }),
          ),
        ).pipe(
          Effect.as(key),
          Effect.catchCause((cause) =>
            Effect.as(Effect.logWarning("receipt not stored", cause), key),
          ),
          Effect.withSpan("Receipts.store", { attributes: { "receipt.key": key } }),
        );
      },
      list: (ticketId) =>
        Host.withRuntimeContext(bucket.list({ prefix: `${ticketId}/` })).pipe(
          Effect.map((listed) => listed.objects.map((object) => object.key)),
          Effect.orDie,
          Effect.withSpan("Receipts.list"),
        ),
    });
  }),
).pipe(Layer.provide(Cloudflare.R2.ReadWriteBucketBinding));
