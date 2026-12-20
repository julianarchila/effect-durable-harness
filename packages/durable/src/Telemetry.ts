/**
 * The kernel's telemetry vocabulary: the spans, span events and
 * metrics the Harness records through Effect's `Tracer` and `Metric`, and the trace carrier it stores on
 * submissions and tasks.
 *
 * The kernel never chooses an exporter: a host provides a `Tracer` (`Cloudflare.Telemetry()` in
 * `@effect-durable-harness/cloudflare`, `OtlpTracer` elsewhere) and reads the metrics from Effect's `MetricRegistry`. Every
 * attribute is a scalar. The `durable.*` attributes name a durable record or a fixed category; content (prompts, model
 * output, tool payloads) is recorded only on the GenAI spans, and only when the consumer opts in.
 *
 * **Spans**
 *
 * - `durable.submit`: a public submission's admission (`Conversation.submit`, `Conversation.admit`). An input or a
 *   continue starts a root trace linked to its caller; a write is its caller's child. Start: `durable.conversation.id`,
 *   `durable.submission.type`; end: `durable.submission.id`, `durable.submission.result` (`queued`, `placed`, `done`).
 * - `durable.phase`: one phase invocation of a task, its decision commit included, never a wait or a restart. Its
 *   parent is the task's stored carrier; the first invocation links the task's stored links. Start:
 *   `durable.task.id`, `durable.task.name`, `durable.conversation.id`, `durable.phase.name`, `durable.phase.kind` (`run`,
 *   `abort`), `durable.phase.resumed`, `durable.phase.attempt`; end: `durable.phase.outcome` (`next=<phase>`, `waiting`,
 *   `sleeping`, `done`, `faulted`, `aborted`), `durable.tool.name` and `durable.tool.call_id` for a tool call. A phase
 *   whose task ended `faulted`, `failed` or `orphaned` exits with a failure, `durable.phase.error` naming the category
 *   (`task_faulted`, `task_failed`, `task_orphaned`); an aborted one exits with success.
 * - Both carry `durable.trace.id`, the span's Effect trace id, and, when they link other traces, `durable.trace.links`,
 *   their ids joined by commas. A backend that keeps only scalar attributes, as Cloudflare's does, follows a trace
 *   across invocations with them.
 *
 * **Span events**, on the submit or phase span of the commit's caller (or the caller's own span):
 *
 * - `durable.entry` (`durable.entry.id`, `durable.entry.kind`) and `durable.submission` (`durable.submission.id`,
 *   `durable.submission.status`, `durable.answer.entry_id`) once a commit is stored; never for a rolled-back one.
 * - `durable.checkpoint` (`durable.phase.name`): the running checkpoint's phase changed inside a phase.
 * - `durable.report` (`durable.report.type`, `durable.report.reason`, `durable.report.extension`, `durable.task.id`): a report.
 *
 * **GenAI spans** follow the OpenTelemetry GenAI semantic conventions (v1.37–v1.41, the version GenAI backends read
 * today), so any exporter that reads them shows the agent with no translation. Each also keeps its `durable.*` attributes.
 *
 * - `invoke_agent {agent}` (internal): one run of a conversation, from its first generation phase in the process until
 *   no generation task of the conversation is live; the run's phases, model requests and tool calls are its
 *   descendants. A run that a restart or an eviction resumes opens a new one in the same trace
 *   (`durable.phase.resumed`), and the old one is never exported. `gen_ai.operation.name` (`invoke_agent`),
 *   `gen_ai.agent.name`, `gen_ai.conversation.id` (once a model request ran), `durable.task.id`,
 *   `durable.conversation.id`.
 * - `chat {model}` (client): one model request, a child of the `request` phase, with `gen_ai.operation.name` (`chat`),
 *   `gen_ai.provider.name`, `gen_ai.request.model`, `gen_ai.response.id`, `gen_ai.response.model`,
 *   `gen_ai.response.finish_reasons`, `gen_ai.usage.input_tokens` (cached tokens included),
 *   `gen_ai.usage.output_tokens`, `gen_ai.usage.cache_read.input_tokens`, `gen_ai.usage.cache_creation.input_tokens`,
 *   `gen_ai.usage.reasoning.output_tokens`, `durable.usage.cost`, the identity attributes, `durable.task.id`,
 *   `durable.conversation.id` and `durable.generation.attempt`. A request that ends with stop reason `error` exits with
 *   a failure.
 * - `execute_tool {tool}` (internal): one tool call's execution, with `gen_ai.operation.name` (`execute_tool`),
 *   `gen_ai.tool.name`, `gen_ai.tool.call.id`, `gen_ai.tool.type` (`function`), the identity attributes,
 *   `durable.task.id`, `durable.tool.name` and `durable.tool.call_id`.
 *
 * `gen_ai.conversation.id` is the conversation's provider session (`ProviderSession`): stable across restarts, new for
 * a fork. `gen_ai.agent.name` comes from {@link GenAI}, and is left out without one.
 *
 * **Content** is recorded only when the consumer opts in ({@link GenAI} `captureContent`), as JSON strings in the
 * GenAI message format: `gen_ai.input.messages`, `gen_ai.system_instructions`, `gen_ai.tool.definitions` and
 * `gen_ai.output.messages` on `chat`; `gen_ai.tool.call.arguments` and `gen_ai.tool.call.result` on `execute_tool`.
 * Images are replaced by a placeholder. Without the opt-in no prompt, model output or tool payload is recorded.
 *
 * @since 0.0.0
 */
import * as Context from "effect/Context";
import * as Layer from "effect/Layer";
import * as Metric from "effect/Metric";
import * as Schema from "effect/Schema";
import * as Tracer from "effect/Tracer";

/**
 * What the GenAI spans record beyond the kernel's own facts: the consumer's choices.
 *
 * @category models
 * @since 0.3.0
 */
export interface GenAIOptions {
  /**
   * `gen_ai.agent.name`: a low-cardinality name of the agent, such as `support`. A GenAI backend groups runs by it.
   * Omitted: not recorded.
   */
  readonly agentName?: string | undefined;
  /**
   * Record prompts, system instructions, tool definitions, model output, tool arguments and tool results on the GenAI
   * spans. Off by default, as the conventions require.
   */
  readonly captureContent?: boolean | undefined;
}

/**
 * The GenAI options the Harness reads, from the context the Harness is built in. Empty by default: no agent name,
 * no content.
 *
 * @category services
 * @since 0.3.0
 */
export const GenAI: Context.Reference<GenAIOptions> = Context.Reference<GenAIOptions>(
  "@effect-durable-harness/core/Telemetry/GenAI",
  { defaultValue: () => ({}) },
);

/**
 * Provides {@link GenAI}: provide it to the Harness's layer.
 *
 * ```ts
 * Harness.layer(options).pipe(Layer.provide(Telemetry.layerGenAI({ agentName: "support", captureContent: true })))
 * ```
 *
 * @category layers
 * @since 0.3.0
 */
export const layerGenAI = (options: GenAIOptions): Layer.Layer<never> =>
  Layer.succeed(GenAI, options);

/**
 * The stored identity of a span, for a later invocation to continue or link its trace:
 * Effect's trace and span ids and the sampling decision. A submission keeps its admission span's; a task the
 * span that created it, unless created with `trace: "root"`.
 *
 * @category models
 * @since 0.0.0
 */
export const TraceCarrier = Schema.Struct({
  traceId: Schema.String,
  spanId: Schema.String,
  sampled: Schema.optionalKey(Schema.Boolean),
});

/**
 * @category models
 * @since 0.0.0
 */
export type TraceCarrier = typeof TraceCarrier.Type;

/**
 * The carrier of a span.
 *
 * @category constructors
 * @since 0.0.0
 */
export const carrierOf = (span: Tracer.AnySpan): TraceCarrier =>
  span.sampled
    ? { traceId: span.traceId, spanId: span.spanId }
    : { traceId: span.traceId, spanId: span.spanId, sampled: false };

/**
 * The span a carrier stands for, as the parent or the link of a span.
 *
 * @category constructors
 * @since 0.0.0
 */
export const spanOf = (carrier: TraceCarrier): Tracer.ExternalSpan =>
  Tracer.externalSpan({
    traceId: carrier.traceId,
    spanId: carrier.spanId,
    sampled: carrier.sampled ?? true,
  });

/**
 * Span names.
 *
 * @category constants
 * @since 0.0.0
 */
export const Spans = {
  submit: "durable.submit",
  phase: "durable.phase",
} as const;

/**
 * Span event names. `replay` marks a nested call that returned a result an earlier attempt stored.
 *
 * @category constants
 * @since 0.0.0
 */
export const Events = {
  entry: "durable.entry",
  submission: "durable.submission",
  checkpoint: "durable.checkpoint",
  report: "durable.report",
  replay: "durable.replay",
} as const;

/**
 * Reports raised, by their fixed kind: attribute `type`. Each function returns the
 * metric of one attribute set; read them all from the `MetricRegistry`, as an exporter does.
 *
 * @category metrics
 * @since 0.0.0
 */
export const reports = (attributes: { readonly type: string }) =>
  Metric.counter("durable.reports", {
    description: "Reports raised, grouped by their fixed kind.",
    incremental: true,
    attributes,
  });

/**
 * Duration in milliseconds of a phase invocation and its decision commit: attributes `task`, `phase`, `outcome`.
 *
 * @category metrics
 * @since 0.0.0
 */
export const phaseDuration = (attributes: {
  readonly task: string;
  readonly phase: string;
  readonly outcome: string;
}) =>
  Metric.histogram("durable.phase.duration", {
    description: "Duration of a phase invocation and its decision commit, in milliseconds.",
    boundaries: Metric.exponentialBoundaries({ start: 1, factor: 4, count: 10 }),
    attributes,
  });

/**
 * Live tasks this Harness holds, by attribute `task`: counted in when loaded or created, out at terminal
 * settlement or close (an up-down counter).
 *
 * @category metrics
 * @since 0.0.0
 */
export const tasksActive = (attributes: { readonly task: string }) =>
  Metric.counter("durable.tasks.active", {
    description: "Live tasks held by this Harness; decremented at terminal settlement or close.",
    attributes,
  });
