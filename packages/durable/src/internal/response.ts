// A transcript's model responses as context derivation reads them: which contribute, and what a keep edit leaves of
// one. The transaction checks a keep edit's target with it, so it imports no module that builds on `Tx`.
import type { AssistantMessage, Message } from "../Message.ts";
import type { EntryRecord } from "../Records.ts";

// These assistant messages stay in the transcript but never reach a provider, unless a keep edit brings one back.
export const EXCLUDED_STOP_REASONS: ReadonlySet<AssistantMessage["stopReason"]> = new Set([
  "aborted",
  "error",
  "deferred",
]);

/** The model response an entry holds: its only message, an assistant one. */
export const responseOf = (entry: EntryRecord): AssistantMessage | undefined => {
  const [message, ...others] = entry.model ?? [];
  return others.length === 0 && message?.role === "assistant" ? message : undefined;
};

/**
 * `message` saying only `text`, with the calls that ran: those of a response that ended in them. Any other response's
 * calls never got a task. The replay data that no longer holds goes: the text's signature, the response's ID, and
 * the thinking, except the thinking before the text of a response whose calls stay. Providers ask for it, and for the
 * calls' own signatures, while those calls' results are being answered, and it depends on nothing that changed;
 * thinking after the text was written with the original text before it.
 */
export const keepText = (message: AssistantMessage, text: string): ReadonlyArray<Message> => {
  const written = message.content.flatMap((block) => (block.type === "text" ? [block.text] : []));
  if (!EXCLUDED_STOP_REASONS.has(message.stopReason) && written.join("") === text) return [message];
  const ran =
    message.stopReason === "toolUse" && message.content.some((block) => block.type === "toolCall");
  const content: Array<AssistantMessage["content"][number]> = [];
  let placed = false;
  const place = () => {
    if (!placed && text !== "") content.push({ type: "text", text });
    placed = true;
  };
  for (const block of message.content) {
    if (block.type === "thinking") {
      if (ran && !placed) content.push(block);
      continue;
    }
    // Every text becomes one, where the first was, or before the first call.
    place();
    if (ran && block.type === "toolCall") content.push(block);
  }
  place();
  if (content.length === 0) return [];
  const {
    responseId: _responseId,
    rawStopReason: _rawStopReason,
    endTurn: _endTurn,
    errorMessage: _errorMessage,
    deferred: _deferred,
    ...kept
  } = message;
  return [{ ...kept, content, stopReason: ran ? "toolUse" : "stop" }];
};
