/** What `status` answers about a Session: its transcript, its tool results, its reports and its live tasks. */
import type * as Harness from "@effect-durable-harness/core/Harness";
import type { Message } from "@effect-durable-harness/core/Message";
import type { Session } from "@effect-durable-harness/core/Session";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import type * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import type { SessionStatus, TranscriptEntry } from "./protocol.ts";
import { Reports } from "./sensors.ts";

export const statusOf = (
  harness: Harness.Harness["Service"],
  session: Session["Service"],
  conversation: Harness.Conversation,
): Effect.Effect<SessionStatus> =>
  Effect.gen(function* () {
    const entries = yield* Stream.runCollect(conversation.entries({ order: "ascending" }));
    const messages = Array.from(entries).flatMap((entry) => entry.model ?? []);
    const inspection = yield* harness.inspect;
    const reports = yield* session.snapshot(Reports);
    return {
      transcript: messages.flatMap(transcriptEntry),
      results: messages.flatMap((message) =>
        message.role === "toolResult"
          ? [
              {
                text: textOf(message),
                isError: message.isError,
                // SAFETY: a stored result's details are JSON.
                details: (message.details ?? null) as Schema.Json,
              },
            ]
          : [],
      ),
      reports: Option.match(reports, { onNone: () => [], onSome: (doc) => doc.reports }),
      tasks: inspection.tasks.map((task) => ({ kind: task.record.kind, state: task.state.kind })),
    };
  }).pipe(Effect.orDie);

const transcriptEntry = (message: Message): Array<TranscriptEntry> => {
  switch (message.role) {
    case "system":
      return [];
    case "assistant":
      return [
        {
          role: "assistant",
          text: textOf(message),
          toolCalls: message.content.flatMap((part) =>
            part.type === "toolCall" ? [{ name: part.name, arguments: part.arguments }] : [],
          ),
          usage: {
            input: message.usage.input,
            output: message.usage.output,
            cost: message.usage.cost.total,
          },
        },
      ];
    case "toolResult":
      return [{ role: "toolResult", text: textOf(message), isError: message.isError }];
    default:
      return [{ role: message.role, text: textOf(message) }];
  }
};

const textOf = (message: Message): string => {
  if (message.role === "system") return "";
  if (Predicate.isString(message.content)) return message.content;
  return message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("\n");
};
