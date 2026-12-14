/** The shop's data, as its services, its payment gateway and their clients exchange it. */
import * as Schema from "effect/Schema";

/** An order, as the shop's database holds it. */
export const Order = Schema.Struct({
  id: Schema.String,
  customerId: Schema.String,
  status: Schema.String,
  item: Schema.String,
  totalCents: Schema.Number,
  refundedCents: Schema.Number,
  chargeId: Schema.String,
  placedAt: Schema.Number,
});
export type Order = typeof Order.Type;

/** The refund policy, kept in KV so the shop changes it without a deploy. */
export const RefundPolicy = Schema.Struct({
  /** How long after the order a refund is allowed. */
  windowDays: Schema.Number,
  /** The largest refund the agent may make on its own; more goes to a person. */
  maxAgentCents: Schema.Number,
});
export type RefundPolicy = typeof RefundPolicy.Type;

/** What the payment gateway answers for a refund. */
export const RefundReceipt = Schema.Struct({ refundId: Schema.String, duplicate: Schema.Boolean });

/** The gateway's refunds of one charge. */
export const RefundLedger = Schema.Struct({
  refunds: Schema.Array(
    Schema.Struct({ refundId: Schema.String, amountCents: Schema.Number, key: Schema.String }),
  ),
});
