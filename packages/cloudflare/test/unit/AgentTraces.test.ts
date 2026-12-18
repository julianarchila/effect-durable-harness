// The Agents dashboard telemetry (`src/AgentTraces.ts`) over a recording binding: Effect's OTLP exporter, sending only
// the GenAI spans, each under its nearest GenAI ancestor, in one OTLP/JSON batch per flush.
import { assert, describe, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Tracer from "effect/Tracer";
import * as OtlpExporter from "effect/observability/OtlpExporter";
import type * as OtlpTracer from "effect/observability/OtlpTracer";
import * as AgentTraces from "../../src/AgentTraces.ts";

const recordingBinding = () => {
  const payloads: Array<OtlpTracer.TraceData> = [];
  const binding: AgentTraces.OtlpBinding = {
    ingest: (payload) => {
      payloads.push(payload);
      return Promise.resolve(new Response(null, { status: 200 }));
    },
  };
  return { payloads, binding };
};

const spansOf = (payload: OtlpTracer.TraceData | undefined) =>
  payload?.resourceSpans.flatMap((resource) =>
    resource.scopeSpans.flatMap((scope) => scope.spans),
  ) ?? [];

/** Runs `effect` traced by the telemetry over `binding`, and flushes it. */
const traced = <A>(binding: AgentTraces.OtlpBinding, effect: Effect.Effect<A>) =>
  Effect.gen(function* () {
    const telemetry = yield* Layer.build(AgentTraces.layer(binding));
    const result = yield* Effect.provideContext(effect, telemetry);
    yield* Context.get(telemetry, OtlpExporter.Flusher).flush;
    return result;
  });

const currentSpan = Effect.orDie(Effect.currentSpan);

describe("AgentTraces", () => {
  it.effect("sends the GenAI spans only, each under its nearest GenAI ancestor", () =>
    Effect.gen(function* () {
      const { payloads, binding } = recordingBinding();
      const [submit, run] = yield* traced(
        binding,
        Effect.gen(function* () {
          const phase = yield* Effect.andThen(
            Effect.void.pipe(
              Effect.withSpan("chat model-1", {
                kind: "client",
                attributes: { "gen_ai.usage.input_tokens": 12 },
              }),
            ),
            currentSpan,
          ).pipe(Effect.withSpan("durable.phase"));
          // A tool task's phase hangs from the stored carrier of the phase that created it.
          yield* Effect.void.pipe(
            Effect.withSpan("execute_tool lookup"),
            Effect.withSpan("durable.phase"),
            Effect.withParentSpan(
              Tracer.externalSpan({ spanId: phase.spanId, traceId: phase.traceId }),
            ),
          );
          return yield* currentSpan;
        }).pipe(
          Effect.withSpan("invoke_agent support"),
          Effect.flatMap((run) => Effect.map(currentSpan, (submit) => [submit, run] as const)),
          Effect.withSpan("durable.submit"),
        ),
      );
      assert.strictEqual(payloads.length, 1);
      const sent = spansOf(payloads[0]);
      assert.deepStrictEqual(
        sent.map((span) => [span.name, span.parentSpanId]),
        [
          ["chat model-1", run.spanId],
          ["execute_tool lookup", run.spanId],
          ["invoke_agent support", undefined],
        ],
      );
      // The run starts the dashboard's tree, in its submission's trace: the kernel continues a run by its trace.
      assert.strictEqual(run.traceId, submit.traceId);
      assert.isTrue(sent.every((span) => span.traceId === submit.traceId.padStart(32, "0")));
      const chat = sent.find((span) => span.name === "chat model-1");
      assert.strictEqual(chat?.kind, 3);
      assert.deepInclude(chat?.attributes ?? [], {
        key: "gen_ai.usage.input_tokens",
        value: { intValue: 12 },
      });
    }),
  );

  it.effect("sends a run without its parent in whichever flush it ends", () =>
    Effect.gen(function* () {
      const { payloads, binding } = recordingBinding();
      const telemetry = yield* Layer.build(AgentTraces.layer(binding));
      const flush = Context.get(telemetry, OtlpExporter.Flusher).flush;
      const run = yield* Effect.provideContext(
        Effect.makeSpan("invoke_agent support").pipe(Effect.withSpan("durable.submit")),
        telemetry,
      );
      yield* Effect.provideContext(
        Effect.void.pipe(Effect.withSpan("chat model-1"), Effect.withParentSpan(run)),
        telemetry,
      );
      yield* flush;
      run.end(yield* Clock.currentTimeNanos, Exit.void);
      yield* flush;
      assert.deepStrictEqual(
        payloads.map((payload) => spansOf(payload).map((span) => [span.name, span.parentSpanId])),
        [[["chat model-1", run.spanId]], [["invoke_agent support", undefined]]],
      );
    }),
  );
});
