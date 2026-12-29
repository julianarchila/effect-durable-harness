// A keep edit through the Harness, on every backend: what the next request reads of a response its reader did not
// receive whole, where a wrong target is rejected, and how the edit meets a run, a fork and a compaction. The message
// it derives is covered in `Context.test.ts`.
import { assert, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as AgentTool from "../src/AgentTool.ts";
import { AssistantEntry } from "../src/Entry.ts";
import * as Extension from "../src/Extension.ts";
import type { Conversation } from "../src/Harness.ts";
import { EntryId } from "../src/Ids.ts";
import { LiveDoc } from "../src/Live.ts";
import type { Message } from "../src/Message.ts";
import type { ContextEdit } from "../src/Records.ts";
import { fauxAssistantMessage, fauxText, fauxToolCall } from "../src/testing/FauxModel.ts";
import { Tx } from "../src/Tx.ts";
import { allEntries, chatSetup, openChat, waitFor } from "./ChatSupport.ts";
import {
  answer,
  type Chat,
  finished,
  gated,
  open,
  result,
  settle,
  summary,
  text,
  turn,
  userText,
} from "./CompactionSupport.ts";
import { controlledStorage, describeEachBackend, run } from "./SessionSupport.ts";

/** Compact rendering of what a request says, without its system message. */
const said = (messages: ReadonlyArray<Message>): Array<string> =>
  messages.flatMap((message) => {
    if (message.role === "system") return [];
    if (message.role !== "assistant") return [`${message.role}: ${userText(message)}`];
    return [
      `assistant: ${message.content
        .map((block) => (block.type === "text" ? block.text : `<${block.type}>`))
        .join(" ")}`,
    ];
  });

/** The conversation's model responses, oldest first. */
const responses = (conversation: Conversation) =>
  Effect.map(allEntries(conversation), (entries) => entries.filter(AssistantEntry.is));

const keep = (target: EntryId, received: string): ContextEdit => ({
  target,
  action: "keep",
  text: received,
});

const write = (conversation: Conversation, ...edits: ReadonlyArray<ContextEdit>) =>
  conversation.submit({ type: "write", entry: { kind: "app.received", edits } });

const lastRequest = (chat: Chat) => said(chat.faux.agentRequests.at(-1)!.messages);

const ownerless = { ownership: { kind: "ownerless" } } as const;

describeEachBackend("keep edits", (backend) => {
  it.effect("tell the model what was read of an answer stopped while it streamed", () =>
    run(backend)(
      Effect.gen(function* () {
        const setup = chatSetup({ tokensPerSecond: 100, tokenSize: { min: 1, max: 1 } });
        setup.faux.setResponses([
          fauxAssistantMessage([fauxText("The office opens at nine. ".repeat(20))]),
          fauxAssistantMessage([fauxText("ok")]),
        ]);
        const { harness, root } = yield* openChat(yield* controlledStorage, setup);
        const stopped = yield* root.submit({ type: "input", content: "when?" });
        yield* waitFor(
          Effect.map(
            harness.session.snapshot(LiveDoc, root.id),
            (live) => live._tag === "Some" && live.value.generation?.message !== undefined,
          ),
        );
        yield* finished(root.abort());
        yield* settle(stopped);
        const [partial] = yield* responses(root);
        assert.deepStrictEqual(said((yield* root.context()).messages), ["user: when?"]);

        yield* settle(yield* write(root, keep(partial!.id, "The office")));
        yield* settle(yield* root.submit({ type: "input", content: "go on" }));
        assert.deepStrictEqual(said((yield* root.context()).messages), [
          "user: when?",
          "assistant: The office",
          "user: go on",
          "assistant: ok",
        ]);
        // The history keeps the response as the model wrote it.
        assert.deepStrictEqual((yield* responses(root))[0], partial);
        yield* harness.close;
      }),
    ),
  );

  it.effect("cut a finished answer, per response of a turn with tools", () =>
    run(backend)(
      Effect.gen(function* () {
        const book = AgentTool.make("book", {
          description: "book",
          parameters: Schema.Struct({}),
          execute: () => Effect.succeed(AgentTool.text("booked")),
        });
        const chat = yield* open({
          extensions: [Extension.make({ name: "tools", tools: [book] })],
        });
        chat.faux.agent.push(
          fauxAssistantMessage([fauxText("**One moment.**"), fauxToolCall("book", {})], {
            stopReason: "toolUse",
          }),
          answer("Booked. Anything else?"),
          answer("ok"),
          answer("ok again"),
        );
        yield* settle(yield* chat.root.submit({ type: "input", content: "book it" }));
        const [first, second] = yield* responses(chat.root);
        // The channel dropped the format of the first response and never delivered the second.
        yield* settle(
          yield* write(chat.root, keep(first!.id, "One moment."), keep(second!.id, "")),
        );
        yield* settle(yield* chat.root.submit({ type: "input", content: "hello?" }));
        assert.deepStrictEqual(lastRequest(chat), [
          "user: book it",
          "assistant: One moment. <toolCall>",
          "toolResult: booked",
          "user: hello?",
        ]);
        // A later edit of the same response replaces the earlier one.
        yield* settle(yield* write(chat.root, keep(second!.id, "Booked.")));
        yield* settle(yield* chat.root.submit({ type: "input", content: "yes?" }));
        assert.deepStrictEqual(lastRequest(chat).slice(3, 5), [
          "assistant: Booked.",
          "user: hello?",
        ]);
        yield* chat.harness.close;
      }),
    ),
  );

  it.effect("are rejected where they are written when their target is not a response", () =>
    run(backend)(
      Effect.gen(function* () {
        const chat = yield* open();
        yield* turn(chat, "one", "first");
        const [question] = yield* allEntries(chat.root);
        const [first] = yield* responses(chat.root);
        const fork = yield* chat.root.fork(question!.id, ownerless);
        const rejection = (conversation: Conversation, edit: ContextEdit) =>
          Effect.map(Effect.flip(write(conversation, edit)), (error) =>
            error._tag === "CommitRejected" ? error.reason._tag : error._tag,
          );
        const missing = EntryId.make(999_999);

        // An idle conversation appends the write at once; a busy one queues it, and refuses it as early.
        const release = yield* Deferred.make<void>();
        const reached = yield* Deferred.make<void>();
        const check = Effect.gen(function* () {
          assert.strictEqual(yield* rejection(chat.root, keep(question!.id, "x")), "InvalidEdit");
          assert.strictEqual(yield* rejection(chat.root, keep(missing, "x")), "NotFound");
        });
        yield* check;
        assert.strictEqual(yield* rejection(fork, keep(first!.id, "x")), "NotFound");
        chat.faux.agent.push(gated(release, answer("second"), reached), answer("third"));
        const busy = yield* chat.root.submit({ type: "input", content: "two" });
        yield* finished(Deferred.await(reached));
        yield* check;
        // Every edit is checked there: one refused at the boundary would fail the run.
        const malformed: ContextEdit = {
          target: first!.id,
          action: "replace",
          // SAFETY: deliberately without its timestamp, as an untyped caller may send it.
          messages: [{ role: "user", content: "x" } as Message],
        };
        assert.strictEqual(yield* rejection(chat.root, malformed), "InvalidJson");
        const queued = yield* write(chat.root, keep(first!.id, "fir"));
        assert.strictEqual((yield* queued.status).status, "queued");
        yield* Deferred.succeed(release, undefined);
        assert.strictEqual((yield* settle(busy)).status, "done");
        assert.strictEqual((yield* settle(queued)).status, "done");
        yield* settle(yield* chat.root.submit({ type: "input", content: "three" }));
        assert.deepStrictEqual(lastRequest(chat), [
          "user: one",
          "assistant: fir",
          "user: two",
          "assistant: second",
          "user: three",
        ]);
        yield* chat.harness.close;
      }),
    ),
  );

  it.effect(
    "take a target staged in their own commit, in its conversation or a new fork of it",
    () =>
      run(backend)(
        Effect.gen(function* () {
          const chat = yield* open();
          yield* turn(chat, "one", "first answer");
          const [first] = yield* responses(chat.root);
          const fork = yield* chat.root.commit(
            Effect.gen(function* () {
              const tx = yield* Tx;
              const forked = yield* tx.forkConversation(chat.root.id, first!.id, ownerless);
              const own = yield* tx.appendEntry(AssistantEntry, forked.id, {
                model: [answer("never sent")],
              });
              yield* tx.appendEntry(forked.id, {
                kind: "app.received",
                edits: [keep(first!.id, "first"), keep(own.id, "")],
              });
              return forked.id;
            }),
          );
          const forked = yield* chat.harness.harness.conversation(fork);
          assert.isTrue(forked._tag === "Some");
          if (forked._tag !== "Some") return;
          assert.deepStrictEqual(said((yield* forked.value.context()).messages), [
            "user: one",
            "assistant: first",
          ]);
          // The parent's history is its own.
          assert.deepStrictEqual(said((yield* chat.root.context()).messages), [
            "user: one",
            "assistant: first answer",
          ]);
          yield* chat.harness.close;
        }),
      ),
  );

  it.effect("reach a fork made after them, and the summary of a compaction", () =>
    run(backend)(
      Effect.gen(function* () {
        const chat = yield* open();
        yield* turn(chat, text("u1", 100), "read SECRET");
        yield* turn(chat, text("u2", 100), text("a2", 100));
        yield* turn(chat, text("u3", 100), text("a3", 100));
        const [first] = yield* responses(chat.root);
        const edited = yield* settle(yield* write(chat.root, keep(first!.id, "read")));
        assert.isTrue(edited.type === "write" && edited.status === "done");
        if (edited.type !== "write" || edited.status !== "done") return;
        const fork = yield* chat.root.fork(edited.entry, ownerless);
        assert.strictEqual(said((yield* fork.context()).messages)[1], "assistant: read");

        chat.faux.summaries.push(summary());
        const outcome = yield* result(chat, yield* chat.root.compact());
        assert.strictEqual(outcome.status, "completed");
        const source = userText(chat.faux.summaryRequests[0]!.messages[1]);
        assert.include(source, "[Assistant]: read");
        assert.notInclude(source, "SECRET");
        yield* chat.harness.close;
      }),
    ),
  );
});
