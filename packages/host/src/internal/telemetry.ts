// The object's telemetry: what its fibers and its handlers trace into.
//
// An object outlives its events: a run that a submit started keeps going after the submit returned, and an alarm wakes
// it again later. Alchemy builds a Worker's telemetry once per event, and closes it with the event. So the host has two
// ways to trace an object, and the agent's options choose:
//
// - **The object's own telemetry** (`AgentOptions.telemetry`): a Layer the host builds once per instance, in the
//   instance's scope. Every span of the object, its handlers' included, goes to its `Tracer`, and its loggers log
//   what the object's fibers log. After each event (and after the construction) the host flushes its
//   `OtlpExporter.Flusher`, if it has one, with the engine's `waitUntil` and a 10 s limit. A span that ends between
//   events goes with the exporter's own interval or the next event's flush; an evicted instance loses what its
//   exporter still held. A Layer that fails to build is logged, and the object traces into each event's telemetry.
// - **Each event's telemetry** (no `telemetry`): the object traces into the telemetry Alchemy builds for the event in
//   progress (`Cloudflare.Telemetry()`), through `EventTracer` (`internal/tracer.ts`), with its limits.
import * as Alchemy from "alchemy";
import { RuntimeContext } from "alchemy";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Tracer from "effect/Tracer";
import * as OtlpExporter from "effect/observability/OtlpExporter";
import * as EventTracer from "./tracer.ts";

export interface ObjectTelemetry {
  /** What the object's fibers run with: its `Tracer`, and the telemetry's other services. */
  readonly context: Context.Context<never>;
  /** Runs the instance's construction. */
  readonly construct: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;
  /** Runs one event's handler. */
  readonly during: <A, E, R>(effect: Effect.Effect<A, E, R>) => Effect.Effect<A, E, R>;
}

export const make = (options: {
  /** `AgentOptions.telemetry`. */
  readonly layer: Layer.Layer<never> | undefined;
  /** The context the object's Layer is built in, where Alchemy's per-event telemetry is configured. */
  readonly context: Context.Context<RuntimeContext>;
  /** The instance's scope. */
  readonly scope: Scope.Scope;
  readonly waitUntil: (effect: Effect.Effect<void>) => Effect.Effect<void>;
}): Effect.Effect<ObjectTelemetry> =>
  options.layer === undefined
    ? eachEvent(options)
    : own(options.layer, options).pipe(
        Effect.catchCause((cause) =>
          Effect.logError("The object's telemetry failed to build", cause).pipe(
            Effect.andThen(eachEvent(options)),
          ),
        ),
      );

/** The object's own telemetry, built once per instance and flushed after each event. */
const own = (
  layer: Layer.Layer<never>,
  options: Parameters<typeof make>[0],
): Effect.Effect<ObjectTelemetry> =>
  Effect.map(Layer.buildWithScope(layer, options.scope), (built) => {
    // Its `Tracer` replaces the event's even when the Layer provides none (Effect's default then): one tracer for the
    // whole object.
    const context = Context.add(built, Tracer.Tracer, Context.get(built, Tracer.Tracer));
    const flush = Option.match(Context.getOption(built, OtlpExporter.Flusher), {
      onNone: () => Effect.void,
      // The Flusher has no limit of its own: a hung endpoint would hold every event open.
      onSome: (flusher) =>
        options.waitUntil(Effect.ignore(Effect.timeout(flusher.flush, "10 seconds"))),
    });
    const traced = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      Effect.ensuring(Effect.provideContext(effect, context), flush);
    return { context, construct: traced, during: traced };
  });

/**
 * Each event's telemetry, through `EventTracer`. The construction is traced into the telemetry Alchemy configures for
 * an event, built here for the event that constructs the instance, so the work it resumes is traced there. Its scope
 * is closed once construction ends, as Alchemy closes an event's (`DurableObjectBridge` `execute`): an OTLP exporter
 * flushes then. A child of the instance's scope, so a construction that fails closes it too.
 */
const eachEvent = (options: Parameters<typeof make>[0]): Effect.Effect<ObjectTelemetry> =>
  Effect.gen(function* () {
    const events = EventTracer.make();
    const constructingScope = yield* Scope.fork(options.scope);
    const constructing = yield* Alchemy.Telemetry.buildEventTelemetry(
      options.context,
      constructingScope,
      Context.get(options.context, RuntimeContext).telemetry,
    );
    events.construct(Context.get(constructing, Tracer.Tracer));
    return {
      context: Context.make(Tracer.Tracer, events.tracer),
      construct: (effect) =>
        Effect.ensuring(effect, options.waitUntil(Scope.close(constructingScope, Exit.void))),
      during: events.during,
    };
  });
