/** The data the API Worker and its clients exchange. The shop's own (orders, refunds) are in `@effect-durable-harness/example-shop/protocol`. */
import * as Schema from "effect/Schema";

/** Opens a ticket with its first message; `ticketId` names the ticket's `SupportSession` object. */
export const OpenTicket = Schema.Struct({
  ticketId: Schema.String,
  customerId: Schema.String,
  message: Schema.String,
});
export type OpenTicket = typeof OpenTicket.Type;

/** A person takes the ticket over. */
export const HandOff = Schema.Struct({ email: Schema.String });

/** Issues a customer a token for the session socket (a sample: a real shop issues it at sign-in). */
export const IssueToken = Schema.Struct({ name: Schema.String });

/** A customer behind a socket token. */
export const Customer = Schema.Struct({ customerId: Schema.String, name: Schema.String });
export type Customer = typeof Customer.Type;

/** What `SupportSession.status` answers. */
export const TicketStatus = Schema.Struct({
  ticket: Schema.NullOr(
    Schema.Struct({
      ticketId: Schema.optionalKey(Schema.String),
      customerId: Schema.optionalKey(Schema.String),
      status: Schema.String,
      assignee: Schema.optionalKey(Schema.String),
    }),
  ),
  transcript: Schema.Array(Schema.String),
  tasks: Schema.Array(Schema.Struct({ kind: Schema.String, state: Schema.String })),
  escalations: Schema.Array(Schema.Struct({ reason: Schema.String, paged: Schema.String })),
});
export type TicketStatus = typeof TicketStatus.Type;
