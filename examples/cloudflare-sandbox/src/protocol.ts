/**
 * The example's HTTP API: what clients call (`sessions`) and what containers call (`bridge`). The Worker serves
 * it (`Api.ts`) and the tests call it with `HttpApiClient`.
 */
import { TaskId } from "@effect-durable-harness/core/Ids";
import * as Bridge from "@effect-durable-harness/sandbox/Bridge";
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
  notes: Schema.Array(Schema.Struct({ key: Schema.String, text: Schema.String })),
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
    HttpApiEndpoint.post("crash", "/session/:name/crash", {
      params: SessionParams,
    }),
  ) {}

/** A container's request, routed to the object that owns it by the object id in the path. */
export class BridgeRoutes extends HttpApiGroup.make("bridge").add(
  HttpApiEndpoint.post("call", "/s/:objectId/__harness/bridge/:taskId/:key", {
    params: { objectId: Schema.String, taskId: TaskId, key: Schema.String },
    headers: Bridge.BridgeHeaders,
    payload: Bridge.BridgeMessage,
    success: Bridge.BridgeOk,
    error: Bridge.errors,
  }),
) {}

export class ExampleApi extends HttpApi.make("SandboxExample").add(Sessions).add(BridgeRoutes) {}
