// What one model request records on its `chat {model}` span: the OpenTelemetry GenAI attributes, written with
// `effect/ai/Telemetry` as Effect AI's providers write them, the usage and identity of `internal/genai.ts`, and the
// messages only when the consumer opts in (`Telemetry.GenAI`).
import * as AiTelemetry from "effect/ai/Telemetry";
import * as Data from "effect/Data";
import type * as Tracer from "effect/Tracer";
import type { AssistantMessage, Message } from "../Message.ts";
import type { ResolvedModel } from "../Models.ts";
import * as genai from "./genai.ts";
import * as telemetry from "./telemetry.ts";

/**
 * A request that ended with stop reason `error`, as the span's failure (the message capped at 500 characters).
 * Internal: caught as the span ends, so it reaches the tracer as the span's exit and no caller.
 */
export class ModelRequestFailed extends Data.TaggedError("ModelRequestFailed")<{
  readonly message: string;
  readonly result: AssistantMessage;
}> {}

/**
 * A throw of the tracer while annotating is dropped: telemetry never fails the request it traces, and the
 * request's own reports are about the model.
 */
const dropped = telemetry.drop;

/** The span's name. */
export const spanName = (model: ResolvedModel): string =>
  genai.spanName(genai.Operation.chat, model.id);

/**
 * The request's attributes, when it starts: effect-durable-harness's identity attributes and the GenAI request's, and
 * the messages it sends when `content` is given.
 */
export const annotateRequest = (
  span: Tracer.Span,
  model: ResolvedModel,
  identity: telemetry.Attributes,
  content: ReadonlyArray<Message> | undefined,
): void => {
  telemetry.annotate(span, identity, dropped);
  if (content !== undefined)
    telemetry.guarded(
      () => telemetry.annotate(span, genai.requestContent(content), dropped),
      dropped,
    );
  telemetry.guarded(
    () =>
      AiTelemetry.addGenAIAnnotations(span, {
        provider: { name: model.provider },
        operation: { name: "chat" },
        request: { model: model.id },
      }),
    dropped,
  );
};

/** The response's attributes, from the final message; a message that stopped with `error` is the span's failure. */
export const annotateResponse = (
  span: Tracer.Span,
  message: AssistantMessage,
  content: boolean,
): ModelRequestFailed | undefined => {
  telemetry.guarded(
    () =>
      AiTelemetry.addGenAIAnnotations(span, {
        response: {
          id: message.responseId,
          model: message.responseModel ?? message.model,
          finishReasons: [genai.finishReason(message.stopReason)],
        },
      }),
    dropped,
  );
  telemetry.annotate(span, genai.usageAttributes(message.usage), dropped);
  if (content)
    telemetry.guarded(
      () => telemetry.annotate(span, genai.responseContent(message), dropped),
      dropped,
    );
  if (message.stopReason !== "error") return undefined;
  return new ModelRequestFailed({
    message: (message.errorMessage ?? "").slice(0, 500),
    result: message,
  });
};
