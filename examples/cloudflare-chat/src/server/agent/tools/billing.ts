/**
 * A small company's billing, as tools: its customers, the exchange rates of 2026 and the invoices it issues. The data
 * is made up and deterministic. The model calls them itself or from a program in the sandbox, as the task asks.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Doc from "@effect-durable-harness/core/Doc";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { type Invoice, Invoices } from "../../../protocol.ts";

export const CUSTOMERS = [
  { id: "C-101", name: "Aurora Foods", email: "billing@aurora-foods.example", country: "ES" },
  { id: "C-102", name: "Blue Harbor", email: "ap@blueharbor.example", country: "GB" },
  { id: "C-103", name: "Cobalt Labs", email: "finance@cobaltlabs.example", country: "DE" },
  { id: "C-104", name: "Delta Textiles", email: "pagos@deltatextiles.example", country: "MX" },
  { id: "C-105", name: "Everest Tours", email: "accounts@everest-tours.example", country: "FR" },
  { id: "C-106", name: "Fjord Design", email: "invoices@fjord.example", country: "NO" },
  { id: "C-107", name: "Granada Motors", email: "cartera@granadamotors.example", country: "CO" },
  { id: "C-108", name: "Helios Energy", email: "payables@helios.example", country: "PT" },
] as const;

/** US dollars per unit, at the start of 2026. */
const BASE_RATES = { EUR: 1.08, GBP: 1.27, MXN: 0.055, COP: 0.00025 } as const;
export type Currency = keyof typeof BASE_RATES;
export const CURRENCIES = ["EUR", "GBP", "MXN", "COP"] as const satisfies ReadonlyArray<Currency>;

const START = DateTime.makeUnsafe("2026-01-01T00:00:00Z");

/** The day of 2026 a date names, from 0, or undefined. */
const dayOf = (date: string): number | undefined => {
  if (!/^2026-\d{2}-\d{2}$/u.test(date)) return undefined;
  const at = Option.getOrUndefined(DateTime.make(`${date}T00:00:00Z`));
  // Some engines read 2026-02-31 as a day of March: the round trip tells.
  if (at === undefined || DateTime.formatIsoDateUtc(at) !== date) return undefined;
  return Math.round(Duration.toDays(DateTime.distance(START, at)));
};

/** US dollars per unit of `currency` on `date`, or undefined when none is published: weekends, other years. */
export const rateOf = (currency: Currency, date: string): number | undefined => {
  const day = dayOf(date);
  // 2026 starts on a Thursday.
  if (day === undefined || [2, 3].includes(day % 7)) return undefined;
  const drift = 1 + 0.03 * Math.sin(day / 29 + CURRENCIES.indexOf(currency));
  return Number((BASE_RATES[currency] * drift).toPrecision(6));
};

/** The invoices issued in this session. */
export const InvoicesDoc = Doc.make("chat.invoices", {
  version: 1,
  scope: "session",
  schema: Schema.Struct({ invoices: Invoices }),
  initial: () => ({ invoices: [] }),
  checkpointWhen: () => false,
});

const failed = (text: string) =>
  Effect.succeed({ output: [{ type: "text" as const, text }], isError: true as const });

const json = <A extends Schema.Json>(structuredOutput: A) => ({
  // The model reads the same value a program gets.
  output: [{ type: "text" as const, text: showJson(structuredOutput) }],
  structuredOutput,
});
const showJson = Schema.encodeSync(Schema.fromJsonString(Schema.Json));

export const GetExchangeRate = AgentTool.make("get_exchange_rate", {
  description:
    "The official exchange rate of a currency on a day of 2026: US dollars per unit. None is published on Saturdays and Sundays: use the Friday before.",
  parameters: Schema.Struct({
    currency: Schema.Literals(CURRENCIES),
    date: Schema.String.annotate({ description: "YYYY-MM-DD" }),
  }),
  structuredOutput: Schema.Struct({
    currency: Schema.String,
    date: Schema.String,
    usd_per_unit: Schema.Number,
  }),
  replay: "safe",
  execute: ({ currency, date }) => {
    const rate = rateOf(currency, date);
    return rate === undefined
      ? failed(`No rate is published for ${currency} on ${date}`)
      : Effect.succeed(json({ currency, date, usd_per_unit: rate }));
  },
});

export const FindCustomer = AgentTool.make("find_customer", {
  description: "Finds a customer by the exact email in the billing system.",
  parameters: Schema.Struct({ email: Schema.String }),
  structuredOutput: Schema.Struct({
    id: Schema.String,
    name: Schema.String,
    email: Schema.String,
    country: Schema.String,
  }),
  replay: "safe",
  execute: ({ email }) => {
    const customer = CUSTOMERS.find((one) => one.email === email.trim().toLowerCase());
    return customer === undefined
      ? failed(`No customer has the email ${email}`)
      : Effect.succeed(json({ ...customer }));
  },
});

/** Not idempotent for the caller; one call issues one invoice, however many times the kernel runs it. */
export const CreateInvoice = AgentTool.make("create_invoice", {
  description:
    "Issues an invoice to a customer and sends it. It cannot be undone, and each call issues another one.",
  parameters: Schema.Struct({
    customer_id: Schema.String.annotate({ description: "From find_customer, e.g. C-101" }),
    amount_usd: Schema.Number.annotate({ description: "Rounded to cents" }),
    concept: Schema.String.annotate({ description: "What it charges, as the customer reads it" }),
  }),
  structuredOutput: Schema.Struct({ invoice_id: Schema.String }),
  execute: ({ customer_id, amount_usd, concept }, call) =>
    Effect.gen(function* () {
      if (!CUSTOMERS.some((one) => one.id === customer_id)) {
        return yield* failed(`No customer ${customer_id}`);
      }
      if (!(amount_usd > 0)) return yield* failed("amount_usd must be more than 0");
      const key = call.key("invoice");
      const invoice_id = yield* call.commit(
        Effect.gen(function* () {
          const doc = yield* InvoicesDoc.get();
          const existing = doc.invoices.find((one) => one.key === key);
          if (existing !== undefined) return existing.id;
          const invoice: Invoice = {
            id: `INV-${String(doc.invoices.length + 1).padStart(3, "0")}`,
            key,
            customer_id,
            amount_usd: Math.round(amount_usd * 100) / 100,
            concept,
          };
          doc.invoices.push(invoice);
          return invoice.id;
        }),
      );
      return json({ invoice_id });
    }),
});
