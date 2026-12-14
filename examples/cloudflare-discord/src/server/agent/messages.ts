/**
 * The text the bot writes to Discord, built from the transcript. Pure functions; both tasks use them.
 */
import type { Message } from "@effect-durable-harness/core/Message";
import * as Predicate from "effect/Predicate";
import { MESSAGE_LIMIT, type MessageBody } from "../../protocol.ts";

/** What an `/ask` shows when the agent gave no answer, so the response does not stay "thinking". */
export const NO_ANSWER = "Sorry, I couldn't answer that one. Please try again.";

/** The text of an assistant message; empty for any other. */
export const assistantText = (message: Message): string => {
  if (message.role !== "assistant") return "";
  if (Predicate.isString(message.content)) return message.content;
  return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("");
};

/** What a message body is built from: the text, the nonce that makes a resend harmless, and what it answers. */
export interface MessageInput {
  readonly text: string;
  /** Unique across every channel the bot writes to: Discord scopes nonces to the author. */
  readonly nonce: string;
  /** The message this one replies to, if any. */
  readonly replyTo?: string | undefined;
}

/**
 * A message body Discord accepts: never empty, cut to Discord's limit, and with mention parsing off, so text the
 * model wrote cannot ping `@everyone` or a role.
 */
export const messageBody = ({ text, nonce, replyTo }: MessageInput): MessageBody => {
  const trimmed = text.trim();
  const content =
    trimmed.length === 0
      ? NO_ANSWER
      : trimmed.length <= MESSAGE_LIMIT
        ? trimmed
        : `${truncate(trimmed, MESSAGE_LIMIT - 1)}…`;
  const body = { content, allowed_mentions: { parse: [] }, nonce, enforce_nonce: true };
  return replyTo === undefined
    ? body
    : { ...body, message_reference: { message_id: replyTo, fail_if_not_exists: false } };
};

/** The longest prefix of whole code points within `limit` UTF-16 units: a cut never splits a surrogate pair. */
const truncate = (text: string, limit: number): string => {
  let cut = "";
  for (const char of text) {
    if (cut.length + char.length > limit) break;
    cut += char;
  }
  return cut;
};
