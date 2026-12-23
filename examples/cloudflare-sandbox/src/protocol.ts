/**
 * The example's HTTP API: what clients call (`sessions`) and what containers call (the adapter's `BridgeRoutes`).
 * The Worker serves it (`Api.ts`) and the tests call it with `HttpApiClient`.
 */
import { BridgeRoutes } from "@effect-durable-harness/sandbox-cloudflare/CloudflareSandbox";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiEndpoint from "effect/http-api/HttpApiEndpoint";
import * as HttpApiGroup from "effect/http-api/HttpApiGroup";
import * as HttpApiSchema from "effect/http-api/HttpApiSchema";
import * as Schema from "effect/Schema";

export const TranscriptEntry = Schema.Struct({
  role: Schema.String,
  text: Schema.String,
  toolCalls: Schema.optionalKey(
    Schema.Array(Schema.Struct({ name: Schema.String, arguments: Schema.Json })),
  ),
  isError: Schema.optionalKey(Schema.Boolean),
  usage: Schema.optionalKey(
    Schema.Struct({ input: Schema.Number, output: Schema.Number, cost: Schema.Number }),
  ),
});
export type TranscriptEntry = typeof TranscriptEntry.Type;

export const SessionStatus = Schema.Struct({
  /** Each tool result's text, oldest first. */
  results: Schema.Array(
    Schema.Struct({ text: Schema.String, isError: Schema.Boolean, details: Schema.Json }),
  ),
  /** What `save_report` filed. */
  reports: Schema.Array(
    Schema.Struct({ id: Schema.String, title: Schema.String, body: Schema.String }),
  ),
  tasks: Schema.Array(Schema.Struct({ kind: Schema.String, state: Schema.String })),
  /** Every model message, oldest first: what the model said, the calls it made and what they cost. */
  transcript: Schema.Array(TranscriptEntry),
});
export type SessionStatus = typeof SessionStatus.Type;

const SessionParams = { name: Schema.String };

export class Sessions extends HttpApiGroup.make("sessions")
  .add(
    HttpApiEndpoint.post("submit", "/session/:name/submit", {
      params: SessionParams,
      payload: Schema.String.pipe(HttpApiSchema.asText()),
      success: Schema.Struct({ submissionId: Schema.Number }),
    }),
  )
  .add(
    HttpApiEndpoint.get("status", "/session/:name", {
      params: SessionParams,
      success: SessionStatus,
    }),
  )
  .add(
    HttpApiEndpoint.delete("destroy", "/session/:name", {
      params: SessionParams,
    }),
  )
  .add(
    HttpApiEndpoint.post("crash", "/session/:name/crash", {
      params: SessionParams,
    }),
  ) {}

export class ExampleApi extends HttpApi.make("SandboxExample").add(Sessions).add(BridgeRoutes) {}
