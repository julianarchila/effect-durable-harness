/**
 * Pure transcript helpers and the first pass of `transformMessages`: what is done to a context before a provider
 * converts it. The helpers take the message list, which is all they read. `getCurrentTools` is the kernel's, public
 * in `@effect-durable-harness/core/Message`, since the kernel uses it too.
 */
import * as Predicate from "effect/Predicate";
import type * as Types from "effect/Types";
import {
  fileLine,
  getCurrentTools,
  type AssistantMessage,
  type FileContent,
  type FileRef,
  type ImageContent,
  type Message,
  type SystemMessage,
  type TextContent,
} from "@effect-durable-harness/core/Message";
import type { RequestFiles, ResolvedModel } from "@effect-durable-harness/core/Models";

const isSystem = (message: Message): message is SystemMessage => message.role === "system";

/** A file's bytes, where a request sends them. */
export interface FileBytes {
  readonly type: "fileBytes";
  readonly file: FileRef;
  readonly bytes: Uint8Array;
}

/** What a provider is given of a user message or a tool result: text, and the media its model reads. */
export type ProviderContent = TextContent | ImageContent | FileBytes;

/** A request's message once every file is its line of text, with its bytes after it where they are sent. */
export type ProviderMessage =
  | Exclude<Message, { readonly role: "user" | "toolResult" }>
  | (Omit<Extract<Message, { readonly role: "user" }>, "content"> & {
      readonly content: string | ReadonlyArray<ProviderContent>;
    })
  | (Omit<Extract<Message, { readonly role: "toolResult" }>, "content"> & {
      readonly content: ReadonlyArray<ProviderContent>;
    });

/** The text of a message's content. */
export const contentText = (
  content: string | ReadonlyArray<{ readonly type: string }>,
  separator = "\n",
): string =>
  Predicate.isString(content)
    ? content
    : content
        .filter((block): block is TextContent => block.type === "text")
        .map((block) => block.text)
        .join(separator);

/** A system message's text: content followed by its sections. */
export const getSystemMessageText = (message: SystemMessage): string => {
  const parts = [contentText(message.content)];
  for (const text of Object.values(message.sections ?? {})) {
    if (text !== null) parts.push(text);
  }
  return parts.filter((part) => part.length > 0).join("\n\n");
};

/** A later system message, sections framed by name. */
export const renderSystemMessageUpdate = (message: SystemMessage): string => {
  const parts: Array<string> = [];
  const text = contentText(message.content);
  if (text.length > 0) parts.push(text);
  for (const [name, value] of Object.entries(message.sections ?? {})) {
    parts.push(
      value === null
        ? `Removed system prompt section "${name}".`
        : `Updated system prompt section "${name}":\n\n${value}`,
    );
  }
  return parts.join("\n\n");
};

/** Every system message replayed into one. */
export const getCurrentSystemMessage = (
  messages: ReadonlyArray<Message>,
): SystemMessage | undefined => {
  const content: Array<string> = [];
  const sections = new Map<string, string>();
  let timestamp: number | undefined;
  for (const message of messages) {
    if (!isSystem(message)) continue;
    timestamp ??= message.timestamp;
    const text = contentText(message.content);
    if (text.length > 0) content.push(text);
    for (const [name, value] of Object.entries(message.sections ?? {})) {
      if (value === null) sections.delete(name);
      else sections.set(name, value);
    }
  }
  const tools = getCurrentTools(messages);
  if (timestamp === undefined && tools.length === 0) return undefined;
  const current: Types.Mutable<SystemMessage> = {
    role: "system",
    content: content.join("\n\n"),
    timestamp: timestamp ?? 0,
  };
  if (sections.size > 0) current.sections = Object.fromEntries(sections);
  if (tools.length > 0) current.toolsAdded = tools;
  return current;
};

/** The replayed system message leads. */
export const collapseSystemMessages = (messages: ReadonlyArray<Message>): Array<Message> => {
  const head = getCurrentSystemMessage(messages);
  const rest = messages.filter((message) => message.role !== "system");
  return head ? [head, ...rest] : rest;
};

/** Later system messages in place, or collapsed. */
export const resolveTranscript = (
  messages: ReadonlyArray<Message>,
  supportsMidConvoSystemMessages: boolean,
): ReadonlyArray<Message> =>
  supportsMidConvoSystemMessages ? messages : collapseSystemMessages(messages);

// -----------------------------------------------------------------------------
// transformMessages, first pass
// -----------------------------------------------------------------------------

export const NON_VISION_USER_IMAGE_PLACEHOLDER = "(image omitted: model does not support images)";
export const NON_VISION_TOOL_IMAGE_PLACEHOLDER =
  "(tool image omitted: model does not support images)";

/** The image types every provider here takes. Another image type (HEIC, SVG) is refused by some. */
const IMAGE_TYPES: ReadonlySet<string> = new Set([
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
]);

/** The input a model must accept to be sent a file's bytes, or none when no model is sent them. */
const fileInput = (file: FileRef): "image" | "pdf" | undefined => {
  const mediaType = file.mediaType.toLowerCase();
  if (IMAGE_TYPES.has(mediaType)) return "image";
  return mediaType === "application/pdf" ? "pdf" : undefined;
};

/** A file's bytes, when the request carries them and its model reads their type. */
const bytesToSend = (
  file: FileRef,
  model: ResolvedModel,
  files: RequestFiles,
): Uint8Array | undefined => {
  const input = fileInput(file);
  return input !== undefined && model.input.includes(input) ? files.get(file.id) : undefined;
};

/**
 * Content as a provider takes it. A file is its line, which names the ID a tool takes, followed by its bytes when
 * the request sends them. An image a model without image input cannot read becomes `placeholder`, one per run of
 * images.
 */
const providerContent = (
  content: ReadonlyArray<TextContent | ImageContent | FileContent>,
  model: ResolvedModel,
  files: RequestFiles,
  placeholder: string,
): Array<ProviderContent> => {
  const vision = model.input.includes("image");
  const result: Array<ProviderContent> = [];
  let previousWasPlaceholder = false;
  for (const block of content) {
    if (block.type === "image" && !vision) {
      if (!previousWasPlaceholder) result.push({ type: "text", text: placeholder });
      previousWasPlaceholder = true;
      continue;
    }
    if (block.type === "file") {
      result.push({ type: "text", text: fileLine(block.file) });
      const bytes = bytesToSend(block.file, model, files);
      if (bytes !== undefined) result.push({ type: "fileBytes", file: block.file, bytes });
      previousWasPlaceholder = false;
      continue;
    }
    result.push(block);
    previousWasPlaceholder = block.type === "text" && block.text === placeholder;
  }
  return result;
};

/**
 * `transformMessages`, first pass: images become a placeholder for a model
 * without image input; a file becomes its line of text, with the bytes a hook loaded when the model reads them; a
 * response from another model loses what only its own model can read (redacted thinking,
 * signatures, empty thinking), and its thinking becomes text.
 *
 * There is no second pass that drops errored or aborted responses and synthesizes missing tool results: the kernel's
 * context derivation already does both before a request. Tool call ids are not normalized either: `@opencode/ai` scrubs them per
 * protocol (`anthropic-messages.ts`, `scrubToolCallID`).
 */
export const transformMessages = (
  messages: ReadonlyArray<Message>,
  model: ResolvedModel,
  files: RequestFiles = new Map(),
): Array<ProviderMessage> =>
  messages.map((message): ProviderMessage => {
    switch (message.role) {
      case "system":
        return message;
      case "user":
        return Predicate.isString(message.content)
          ? { ...message, content: message.content }
          : {
              ...message,
              content: providerContent(
                message.content,
                model,
                files,
                NON_VISION_USER_IMAGE_PLACEHOLDER,
              ),
            };
      case "toolResult":
        return {
          ...message,
          content: providerContent(
            message.content,
            model,
            files,
            NON_VISION_TOOL_IMAGE_PLACEHOLDER,
          ),
        };
      case "assistant":
        return transformAssistant(message, model);
    }
  });

const transformAssistant = (message: AssistantMessage, model: ResolvedModel): AssistantMessage => {
  const isSameModel =
    message.provider === model.provider && message.api === model.api && message.model === model.id;
  const content = message.content.flatMap((block): AssistantMessage["content"] => {
    if (block.type === "thinking") {
      if (block.redacted === true) return isSameModel ? [block] : [];
      if (isSameModel && block.thinkingSignature !== undefined && block.thinkingSignature !== "")
        return [block];
      if (block.thinking.trim() === "") return [];
      if (isSameModel) return [block];
      return [{ type: "text", text: block.thinking }];
    }
    if (block.type === "text") return isSameModel ? [block] : [{ type: "text", text: block.text }];
    if (!isSameModel && block.thoughtSignature !== undefined) {
      const { thoughtSignature: _dropped, ...rest } = block;
      return [rest];
    }
    return [block];
  });
  return { ...message, content };
};
