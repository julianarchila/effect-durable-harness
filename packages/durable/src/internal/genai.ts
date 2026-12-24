// The kernel's OpenTelemetry GenAI vocabulary (`Telemetry.ts`, "GenAI"): span names, the attributes of an agent
// run, a model request and a tool call, and the content a consumer opts into, converted to the GenAI message format.
//
// Names and formats follow the GenAI semantic conventions v1.37–v1.41, the version the GenAI backends read today
// (Cloudflare's Agents dashboard, Axiom, Datadog, Langfuse, PostHog). Content is a JSON string, which v1.37 allows on
// spans and which a backend that keeps only scalar attributes (Cloudflare) can store.
import * as Predicate from "effect/Predicate";
import {
  fileLine,
  getCurrentTools,
  type AssistantMessage,
  type FileContent,
  type ImageContent,
  type Message,
  type StopReason,
  type SystemMessage,
  type TextContent,
  type ToolResultContent,
  type Usage,
} from "../Message.ts";
import * as Option from "effect/Option";
import * as telemetry from "./telemetry.ts";

type Attributes = telemetry.Attributes;

/** `gen_ai.operation.name` values. */
export const Operation = {
  invokeAgent: "invoke_agent",
  chat: "chat",
  executeTool: "execute_tool",
} as const;

/** A span's name: `{operation} {target}`, or the operation alone without a target. */
export const spanName = (operation: string, target: string | undefined): string =>
  target === undefined || target === "" ? operation : `${operation} ${target}`;

// -----------------------------------------------------------------------------
// attributes
// -----------------------------------------------------------------------------

/**
 * The token usage of one model request. `gen_ai.usage.input_tokens` counts every input token, cached ones included,
 * as the conventions define it; the kernel's `usage.input` is the uncached part.
 */
export const usageAttributes = (usage: Usage): Attributes => {
  const attributes: Attributes = {
    "gen_ai.usage.input_tokens": usage.input + usage.cacheRead + usage.cacheWrite,
    "gen_ai.usage.output_tokens": usage.output,
  };
  if (usage.cacheRead > 0) attributes["gen_ai.usage.cache_read.input_tokens"] = usage.cacheRead;
  if (usage.cacheWrite > 0)
    attributes["gen_ai.usage.cache_creation.input_tokens"] = usage.cacheWrite;
  if (usage.reasoning !== undefined && usage.reasoning > 0)
    attributes["gen_ai.usage.reasoning.output_tokens"] = usage.reasoning;
  if (usage.cost.total > 0) attributes["durable.usage.cost"] = usage.cost.total;
  return attributes;
};

/** The identity of the agent and the conversation, on every GenAI span that has them. */
export const identityAttributes = (
  agentName: string | undefined,
  conversation: string | undefined,
): Attributes => {
  const attributes: Attributes = {};
  if (agentName !== undefined && agentName !== "") attributes["gen_ai.agent.name"] = agentName;
  if (conversation !== undefined && conversation !== "")
    attributes["gen_ai.conversation.id"] = conversation;
  return attributes;
};

/** `gen_ai.response.finish_reasons`' value for a stop reason. */
export const finishReason = (reason: StopReason): string =>
  reason === "toolUse" ? "tool_call" : reason;

/**
 * Sets attributes on the `invoke_agent` span of the run the current fiber is in, found among the in-process ancestors
 * of its current span (the phase span's parent). Outside a run, nothing.
 */
export const annotateRun = (attributes: Attributes): void => {
  let current = telemetry.currentSpanUnsafe();
  for (let depth = 0; current?._tag === "Span" && depth < 8; depth++) {
    if (current.attributes.get("gen_ai.operation.name") === Operation.invokeAgent) {
      telemetry.annotate(current, attributes, telemetry.drop);
      return;
    }
    current = Option.getOrUndefined(current.parent);
  }
};

// -----------------------------------------------------------------------------
// content
// -----------------------------------------------------------------------------

/** A message part in the GenAI format. */
type Part =
  | { readonly type: "text"; readonly content: string }
  | { readonly type: "reasoning"; readonly content: string }
  | {
      readonly type: "tool_call";
      readonly id: string;
      readonly name: string;
      readonly arguments: unknown;
    }
  | { readonly type: "tool_call_response"; readonly id: string; readonly response: unknown };

/** A message in the GenAI format. */
interface GenAIMessage {
  readonly role: "system" | "user" | "assistant" | "tool";
  readonly parts: ReadonlyArray<Part>;
  readonly finish_reason?: string;
}

/** An image is not recorded: its bytes would fill the span. */
const IMAGE = "[image]";

/** A block as text: an image by a mark and a file by its line, so no bytes reach a span. */
const blockText = (block: TextContent | ImageContent | FileContent): string => {
  if (block.type === "text") return block.text;
  return block.type === "image" ? IMAGE : fileLine(block.file);
};

const contentParts = (
  content: string | ReadonlyArray<TextContent | ImageContent | FileContent>,
): Array<Part> =>
  Predicate.isString(content)
    ? [{ type: "text", content }]
    : content.map((block) => ({ type: "text", content: blockText(block) }));

/** The text of a tool result, its images and files replaced. */
export const toolResultText = (content: ToolResultContent): string =>
  content.map(blockText).join("\n");

const contentText = (content: SystemMessage["content"]): string =>
  Predicate.isString(content) ? content : content.map((block) => block.text).join("\n");

/**
 * The system instructions of a request: its system messages replayed in order (content, then sections, a removed
 * section left out), as the model reads them.
 */
const systemInstructions = (messages: ReadonlyArray<Message>): Array<Part> => {
  const content: Array<string> = [];
  const sections = new Map<string, string>();
  for (const message of messages) {
    if (message.role !== "system") continue;
    const text = contentText(message.content);
    if (text.length > 0) content.push(text);
    for (const [name, value] of Object.entries(message.sections ?? {})) {
      if (value === null) sections.delete(name);
      else sections.set(name, value);
    }
  }
  const text = [...content, ...sections.values()].join("\n\n");
  return text.length === 0 ? [] : [{ type: "text", content: text }];
};

const assistantParts = (message: AssistantMessage): Array<Part> =>
  message.content.flatMap((block): Array<Part> => {
    switch (block.type) {
      case "text":
        return [{ type: "text", content: block.text }];
      case "thinking":
        return block.redacted === true ? [] : [{ type: "reasoning", content: block.thinking }];
      case "toolCall":
        return [{ type: "tool_call", id: block.id, name: block.name, arguments: block.arguments }];
    }
  });

/** A request's input messages, its system messages left to `systemInstructions`. */
const inputMessages = (messages: ReadonlyArray<Message>): Array<GenAIMessage> =>
  messages.flatMap((message): Array<GenAIMessage> => {
    switch (message.role) {
      case "system":
        return [];
      case "user":
        return [{ role: "user", parts: contentParts(message.content) }];
      case "assistant": {
        const parts = assistantParts(message);
        return parts.length === 0 ? [] : [{ role: "assistant", parts }];
      }
      case "toolResult":
        return [
          {
            role: "tool",
            parts: [
              {
                type: "tool_call_response",
                id: message.toolCallId,
                response: toolResultText(message.content),
              },
            ],
          },
        ];
    }
  });

/** The content attributes of a model request: what it sent, the tools it offered and what it answered. */
export const requestContent = (messages: ReadonlyArray<Message>): Attributes => {
  const attributes: Attributes = {
    "gen_ai.input.messages": JSON.stringify(inputMessages(messages)),
  };
  const system = systemInstructions(messages);
  if (system.length > 0) attributes["gen_ai.system_instructions"] = JSON.stringify(system);
  const tools = getCurrentTools(messages);
  if (tools.length > 0)
    attributes["gen_ai.tool.definitions"] = JSON.stringify(
      tools.map((tool) => ({
        type: "function",
        name: tool.name,
        description: tool.description,
        parameters: tool.parameters,
      })),
    );
  return attributes;
};

/** The content attribute of a model response. */
export const responseContent = (message: AssistantMessage): Attributes => ({
  "gen_ai.output.messages": JSON.stringify([
    {
      role: "assistant",
      parts: assistantParts(message),
      finish_reason: finishReason(message.stopReason),
    } satisfies GenAIMessage,
  ]),
});
