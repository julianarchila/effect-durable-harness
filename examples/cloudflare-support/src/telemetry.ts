/**
 * Where the stack's telemetry goes. With `AXIOM_TOKEN` set (`doppler run --` provides it), every Worker sends its
 * spans and logs to Axiom over OTLP, and one trace follows a ticket's turn across the Workers it reaches: the
 * `SupportSession` object, the `PaymentGateway` its refund tool calls and the `Pager` its escalation reaches through
 * the `Pages` queue. Without it, every Worker traces into Workers Traces (`Cloudflare.Telemetry()`).
 *
 * - `SessionTelemetry`, for the `SupportSession` object: Effect's OTLP exporters as the object's own telemetry
 *   (`AgentOptions.telemetry`), built once per instance and flushed after each event, since a run outlives the event
 *   that started it.
 * - `WorkerTelemetry`, for a plain Worker: Alchemy's OTLP exporters, built for each event, which is all a Worker that
 *   finishes its work within the event needs.
 *
 * A Worker has one `Tracer`: with Axiom, its spans go there instead of Workers Traces, so they keep Effect's ids and
 * join the trace of the call that reached the Worker. Read at init, so Alchemy binds the token to each Worker.
 */
import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as OtlpLogger from "effect/observability/OtlpLogger";
import * as OtlpSerialization from "effect/observability/OtlpSerialization";
import * as OtlpTracer from "effect/observability/OtlpTracer";

/** Axiom's OTLP endpoints, one dataset per signal, when `AXIOM_TOKEN` is set. */
const Axiom = Effect.gen(function* () {
  const token = yield* Config.option(Config.Redacted("AXIOM_TOKEN"));
  const domain = yield* Config.String("AXIOM_DOMAIN").pipe(Config.withDefault("api.axiom.co"));
  const dataset = yield* Config.String("AXIOM_DATASET").pipe(
    Config.withDefault("durable-harness-dev"),
  );
  const signal = (name: "traces" | "logs") => ({
    url: `https://${domain}/v1/${name}`,
    dataset: `${dataset}-${name}`,
  });
  return Option.map(token, (value) => ({
    authorization: Redacted.make(`Bearer ${Redacted.value(value)}`),
    traces: signal("traces"),
    logs: signal("logs"),
  }));
}).pipe(Effect.orDie);

/** The `SupportSession` object's telemetry: Axiom when configured, each event's (Workers Traces) otherwise. */
export const SessionTelemetry: Effect.Effect<Layer.Layer<never> | undefined> = Effect.map(
  Axiom,
  Option.match({
    onNone: () => undefined,
    onSome: ({ authorization, traces, logs }) => {
      const headers = (dataset: string) => ({
        authorization: Redacted.value(authorization),
        "x-axiom-dataset": dataset,
      });
      const resource = { serviceName: "support-session" };
      return Layer.mergeAll(
        OtlpTracer.layer({ url: traces.url, headers: headers(traces.dataset), resource }),
        OtlpLogger.layer({ url: logs.url, headers: headers(logs.dataset), resource }),
      ).pipe(Layer.provide([OtlpSerialization.layerJson, FetchHttpClient.layer]));
    },
  }),
);

/** A plain Worker's telemetry: Axiom when configured, Workers Traces otherwise. */
export const WorkerTelemetry = (serviceName: string) =>
  Layer.unwrap(
    Effect.map(
      Axiom,
      Option.match({
        onNone: () => Cloudflare.Telemetry(),
        onSome: ({ authorization, traces, logs }) =>
          Alchemy.Telemetry.layerOtlp({
            serviceName,
            traces: {
              url: traces.url,
              headers: { authorization, "x-axiom-dataset": traces.dataset },
            },
            logs: { url: logs.url, headers: { authorization, "x-axiom-dataset": logs.dataset } },
          }),
      }),
    ),
  );
