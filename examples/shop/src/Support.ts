/**
 * The shop's support extension: its document, tools and task. Declarations only; the handlers, which request the
 * shop's services, are in `SupportLive.ts`. An app adds `Support` to its agent and provides `SupportHandlers`: the
 * support app per ticket, the Discord bot in a ticket's thread. The tools act for the `Ticket`'s customer, which the
 * app writes, never the model.
 *
 * - `list_orders` (safe): lists the ticket customer's orders, so the model finds the one they describe.
 * - `lookup_order` (safe): reads one of the ticket customer's orders.
 * - `refund_order` (unsafe): refunds within the policy, through the payment gateway, under the call's key.
 * - `escalate` (safe): marks the ticket escalated and creates `NotifyStaff` in the same commit.
 * - `support.notify-staff`: a durable task that pages whoever is on call, retried across restarts.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Doc from "@effect-durable-harness/core/Doc";
import * as Extension from "@effect-durable-harness/core/Extension";
import * as Section from "@effect-durable-harness/core/Section";
import * as Task from "@effect-durable-harness/core/Task";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

/** The ticket, committed with the transcript: who it is for and who has it. */
export const Ticket = Doc.make("support.ticket", {
  version: 1,
  scope: "conversation",
  history: "latest",
  fork: "initial",
  schema: Schema.Struct({
    ticketId: Schema.optionalKey(Schema.String),
    customerId: Schema.optionalKey(Schema.String),
    status: Schema.Literals(["open", "escalated", "human"]),
    assignee: Schema.optionalKey(Schema.String),
  }),
  initial: () => ({ status: "open" as const }),
  checkpointWhen: () => false,
});

export const ListOrders = AgentTool.make("list_orders", {
  description:
    "List the customer's orders, newest first: ID, item, status, total, refunds so far and date. Use it to find " +
    "the order the customer describes without asking for its ID.",
  parameters: Schema.Struct({}),
  replay: "safe",
});

export const LookupOrder = AgentTool.make("lookup_order", {
  description:
    "Look up one of the customer's orders by ID: item, status, total and refunds so far.",
  parameters: Schema.Struct({ orderId: Schema.String }),
  replay: "safe",
});

export const RefundOrder = AgentTool.make("refund_order", {
  description:
    "Refund part or all of one of the customer's orders, in cents. Only within the refund policy; otherwise escalate.",
  parameters: Schema.Struct({ orderId: Schema.String, amountCents: Schema.Number }),
  // Money moves: a call cut off midway is not rerun blindly; the gateway's idempotency key covers a retry.
  replay: "unsafe",
});

export const Escalate = AgentTool.make("escalate", {
  description:
    "Hand the ticket to a person when the customer asks for one or you cannot resolve it.",
  parameters: Schema.Struct({ reason: Schema.String }),
  replay: "safe",
});

export const NotifyStaff = Task.make("support.notify-staff", {
  version: 1,
  input: Schema.Struct({ ticketId: Schema.String, reason: Schema.String }),
  checkpoint: Schema.Struct({ phase: Schema.Literal("page") }),
  result: Schema.Struct({ paged: Schema.String }),
  initial: () => ({ phase: "page" as const }),
});

const Preamble = Section.make(
  "preamble",
  () =>
    Effect.succeed(
      "You are a shop's support agent. Be brief. Once you know the customer, call list_orders to find the order " +
        'they describe ("my keyboard", "my last order"); ask for an order ID only when several orders fit and ' +
        "you cannot tell which. Use lookup_order for one order by ID, refund_order for refunds within policy, and " +
        "escalate when the customer asks for a person or a refund is outside policy.",
    ),
  { tag: false },
);

export const Support = Extension.make("support", {
  tools: [ListOrders, LookupOrder, RefundOrder, Escalate],
  tasks: [NotifyStaff],
  sections: [Preamble],
});
