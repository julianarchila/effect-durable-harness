/**
 * Cloudflare's Agents dashboard for a hosted agent: the object's telemetry (`AgentOptions.telemetry`), which sends the
 * kernel's GenAI spans (`invoke_agent`, `chat`, `execute_tool`) to the Worker's `otlp` binding. Agent traces must be on
 * (Observability → Settings → Agent traces).
 *
 * ```ts
 * const agent = yield* Host.agent(ChatAgent, { telemetry: yield* AgentTraces.telemetry() });
 * ```
 *
 * - **The binding.** `telemetry` binds an `otlp` binding named `OTLP` (or `binding`) to the Worker that hosts the
 *   object, as a binding Layer does at deploy. It has no local simulation: where the binding is absent (`alchemy dev`,
 *   tests) `telemetry` answers none, and the object traces into each event's telemetry.
 * - **What it sends.** Effect's OTLP exporter (`OtlpTracer`), whose batches go to the binding instead of an HTTP
 *   endpoint. Only the GenAI spans, since the binding rejects a batch that carries any other: a span is one when its
 *   name starts with its GenAI operation, as the conventions name them (a deferred request's polls, `durable.generation.poll`,
 *   are not sent). Its parent is its nearest GenAI ancestor (a model
 *   request hangs from its run, not from the phase that made it), and a span with none, such as a run under the
 *   submission that started it or one resumed from a stored parent, starts a trace of its own. Attributes are sent as
 *   they are, content included when the consumer opted in (`Telemetry.layerGenAI`).
 * - **When.** The host flushes the exporter after each event of the object, with `waitUntil`. A span that ends between
 *   events goes with the exporter's interval or the next flush; an evicted instance loses what it held.
 *
 * The object then traces into it only: not into Workers Traces, and not into another OTLP destination. A collector or
 * Cloudflare's own export of the dashboard's traces sends them further.
 *
 * @since 0.3.0
 */
import { AlchemyContext } from "alchemy/AlchemyContext";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Tracer from "effect/Tracer";
import * as HttpBody from "effect/http/HttpBody";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as OtlpExporter from "effect/observability/OtlpExporter";
import * as OtlpSerialization from "effect/observability/OtlpSerialization";
import * as OtlpTracer from "effect/observability/OtlpTracer";

/**
 * @category models
 * @since 0.3.0
 */
export interface AgentTracesOptions {
  /** The binding's name. Default `OTLP`. */
  readonly binding?: string | undefined;
  /** `service.name` of the spans' resource. Default `effect-durable-harness`. */
  readonly serviceName?: string | undefined;
}

/**
 * What the `otlp` binding exposes: `ingest` takes an OTLP/JSON `ExportTraceServiceRequest`.
 *
 * @category models
 * @since 0.3.0
 */
export interface OtlpBinding {
  readonly ingest: (payload: OtlpTracer.TraceData) => Promise<Response>;
}

/**
 * Binds the `otlp` binding to the Worker that hosts the object, and answers the object's telemetry over it: none where
 * the binding is absent. Yield it in the object's outer constructor, where Alchemy plans the Worker's bindings.
 *
 * @category constructors
 * @since 0.3.0
 */
export const telemetry = (
  options: AgentTracesOptions = {},
): Effect.Effect<
  Layer.Layer<never> | undefined,
  never,
  Cloudflare.Worker | Cloudflare.WorkerEnvironment
> =>
  Effect.gen(function* () {
    const name = options.binding ?? "OTLP";
    if (globalThis.__ALCHEMY_RUNTIME__) {
      // SAFETY: the Worker's env, where the binding is `OtlpBinding` when bound.
      const binding = (yield* Cloudflare.WorkerEnvironment)[name] as OtlpBinding | undefined;
      return Predicate.isFunction(binding?.ingest) ? layer(binding, options) : undefined;
    }
    // Local workerd has no `otlp` simulator, so `alchemy dev` and tests leave the binding out.
    const dev = Option.exists(
      yield* Effect.serviceOption(AlchemyContext),
      (context) => context.dev,
    );
    if (!dev) {
      const host = yield* Cloudflare.Worker;
      // SAFETY: `otlp` is a Workers binding type (Wrangler `otlp`) that Alchemy's binding union does not list yet;
      // Cloudflare's script upload takes it as `{ type: "otlp", name }`.
      yield* host.bind(name, { bindings: [{ type: "otlp", name } as never] });
    }
    return undefined;
  });

/**
 * The telemetry over a binding.
 *
 * @category layers
 * @since 0.3.0
 */
export const layer = (
  binding: OtlpBinding,
  options: AgentTracesOptions = {},
): Layer.Layer<OtlpExporter.Flusher> =>
  Layer.unwrap(
    Effect.sync(() => {
      const genAI = genAIOnly();
      return Layer.effect(
        Tracer.Tracer,
        Effect.map(
          OtlpTracer.make({
            // The exporter posts here; `ingest` below answers it with the binding.
            url: "https://otlp.binding/v1/traces",
            resource: { serviceName: options.serviceName ?? "effect-durable-harness" },
          }),
          genAI.tracer,
        ),
      ).pipe(
        Layer.provideMerge(OtlpExporter.layerFlusher),
        Layer.provide(genAI.serialization),
        Layer.provide(Layer.succeed(HttpClient.HttpClient, ingest(binding))),
      );
    }),
  );

const OPERATIONS: ReadonlySet<string> = new Set(["invoke_agent", "chat", "execute_tool"]);

/** Spans remembered by id, oldest forgotten first. */
const REMEMBERED = 20_000;

const remember = <V>(map: Map<string, V>, key: string, value: V) => {
  map.set(key, value);
  if (map.size > REMEMBERED) map.delete(map.keys().next().value ?? "");
};

/**
 * The GenAI spans only, each under its nearest GenAI ancestor. Every span the tracer starts is remembered by its id,
 * so a parent is resolved the same way in process and past a stored carrier (a tool task's phase hangs from its
 * creator's); a parent it never started has none.
 *
 * A GenAI span with no GenAI ancestor (a run under its submission) keeps its parent's trace, as the kernel expects of
 * a child, and the serialization sends it without the parent the binding never sees.
 */
const genAIOnly = () => {
  const nearest = new Map<string, Option.Option<Tracer.AnySpan>>();
  const roots = new Set<string>();
  const tracer = (otlp: Tracer.Tracer): Tracer.Tracer =>
    Tracer.make({
      span: (options) => {
        const ancestor = Option.flatMap(
          options.parent,
          (parent) => nearest.get(parent.spanId) ?? Option.none(),
        );
        if (!OPERATIONS.has(options.name.split(" ", 1)[0] ?? "")) {
          const skipped = new Tracer.NativeSpan(options);
          remember(nearest, skipped.spanId, ancestor);
          return skipped;
        }
        const span = otlp.span(
          Option.isSome(ancestor) ? { ...options, parent: ancestor } : options,
        );
        if (Option.isNone(ancestor)) roots.add(span.spanId);
        // Its ids only: the span itself, its content included, is not held past its end.
        remember(
          nearest,
          span.spanId,
          Option.some<Tracer.AnySpan>(
            Tracer.externalSpan({
              spanId: span.spanId,
              traceId: span.traceId,
              sampled: span.sampled,
            }),
          ),
        );
        return span;
      },
    });
  // The batch itself, as `ingest` takes it: the binding is called, not posted to.
  const serialization = Layer.succeed(OtlpSerialization.OtlpSerialization, {
    traces: (data) =>
      HttpBody.raw({
        resourceSpans: data.resourceSpans.map((resource) => ({
          ...resource,
          scopeSpans: resource.scopeSpans.map((scope) => ({
            ...scope,
            spans: scope.spans.map((span) =>
              roots.delete(span.spanId) ? { ...span, parentSpanId: undefined } : span,
            ),
          })),
        })),
      } satisfies OtlpTracer.TraceData),
    metrics: () => HttpBody.empty,
    logs: () => HttpBody.empty,
  });
  return { tracer, serialization };
};

/** An `HttpClient` that answers the exporter's posts with the binding's `ingest`. */
const ingest = (binding: OtlpBinding): HttpClient.HttpClient =>
  HttpClient.make((request) =>
    Effect.tryPromise({
      // SAFETY: the exporter's body, the `TraceData` the serialization above made.
      try: () => binding.ingest((request.body as HttpBody.Raw).body as OtlpTracer.TraceData),
      catch: (cause) =>
        new HttpClientError.HttpClientError({
          reason: new HttpClientError.TransportError({ request, cause }),
        }),
    }).pipe(Effect.map((response) => HttpClientResponse.fromWeb(request, response))),
  );
