import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Test from "@alchemy.run/test/Vitest";
import * as Effect from "effect/Effect";
import { expect } from "vitest";
import type { FakeLedger } from "../src/protocol.ts";
import {
  BOT_ID,
  crash,
  dispatch,
  eventually,
  injectFaults,
  inspect,
  ledger,
  message,
  refunds,
  snowflake,
} from "./support.ts";

/**
 * The Discord example on local workerd, with the fake model (`src/server/models.ts`) and the fake Discord API
 * (`src/fake/FakeDiscord.ts`). Messages go in as the Gateway's socket hands them over (`POST /gateway/dispatch`), and
 * the bot's writes come out in the fake's ledger. The socket itself is verified on a deployed stage only.
 */
const KEEP_ALIVE_MS = 1_000;
process.env["DISCORD_MODEL"] = "faux";
process.env["DISCORD_API"] = "fake";
process.env["DISCORD_DEBUG_ROUTES"] = "true";
process.env["DISCORD_KEEP_ALIVE_MS"] = String(KEEP_ALIVE_MS);
process.env["DISCORD_APPLICATION_ID"] = BOT_ID;
const { default: Stack } = await import("./alchemy.run.ts");

const { test, beforeAll, afterAll, deploy, destroy } = Test.make({
  providers: Cloudflare.providers(),
  state: Alchemy.localState(),
  dev: true,
});

const stack = beforeAll(deploy(Stack), { timeout: 300_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 300_000 });

const ACCEPTED = { _tag: "Delivered", status: "accepted" } as const;
const DUPLICATE = { _tag: "Delivered", status: "duplicate" } as const;

const written = (current: FakeLedger, count = 1) => current.messages.length >= count;
/** The reminder's post attempts, apart from the bot's replies in the same channel. */
const reminders = (current: FakeLedger) =>
  current.attempts.filter((attempt) => attempt.content.startsWith("⏰"));

test(
  "a mention is answered once, as a reply, however often the Gateway delivers it",
  Effect.gen(function* () {
    const { api, discord } = yield* stack;
    const channel = yield* snowflake;
    const asked = yield* message(channel, "what is a durable object?");
    const [first, second] = yield* Effect.all([dispatch(api, asked), dispatch(api, asked)], {
      concurrency: 2,
    });
    expect([first, second]).toEqual(expect.arrayContaining([ACCEPTED, DUPLICATE]));
    const replied = yield* eventually(ledger(discord, `channel:${channel}`), written);
    expect(replied.messages).toMatchObject([
      { channel_id: channel, content: "answer: what is a durable object?", replyTo: asked.id },
    ]);
    // The message's ID is the nonce: a post cut off and sent again is one message.
    expect(replied.attempts).toMatchObject([
      { kind: "message", outcome: "written", nonce: asked.id },
    ]);
    // A replay after the answer went out, as `RESUME` delivers one.
    expect(yield* dispatch(api, asked)).toEqual(DUPLICATE);
    const state = yield* eventually(inspect(api, channel), (current) => current.tasks.length === 0);
    expect(state.transcript).toEqual([
      "user: [ada] what is a durable object?",
      "assistant: answer: what is a durable object?",
    ]);
    expect(state.channel?.replies[asked.id]?.replyId).toBe(replied.messages[0]?.id);
    expect((yield* ledger(discord, `channel:${channel}`)).attempts).toHaveLength(1);
  }),
);

test(
  "the bot ignores what is not for it, and answers a DM without a mention",
  Effect.gen(function* () {
    const { api, discord } = yield* stack;
    const channel = yield* snowflake;
    expect(yield* dispatch(api, yield* message(channel, "chatting", { mention: false }))).toEqual({
      _tag: "Ignored",
      reason: "not for the bot",
    });
    expect(yield* dispatch(api, yield* message(channel, "beep", { bot: true }))).toEqual({
      _tag: "Ignored",
      reason: "from a bot",
    });
    expect(yield* dispatch(api, yield* message(channel, "", { mention: true }))).toEqual({
      _tag: "Ignored",
      reason: "no text",
    });
    const dm = yield* snowflake;
    expect(
      yield* dispatch(api, yield* message(dm, "hi there", { mention: false, dm: true })),
    ).toEqual(ACCEPTED);
    const replied = yield* eventually(ledger(discord, `channel:${dm}`), written);
    expect(replied.messages).toMatchObject([{ content: "answer: hi there" }]);
    expect((yield* ledger(discord, `channel:${channel}`)).attempts).toEqual([]);
  }),
);

test(
  "a rate-limited reply waits Discord's retry_after durably and posts again",
  Effect.gen(function* () {
    const { api, discord } = yield* stack;
    const channel = yield* snowflake;
    yield* injectFaults(discord, `channel:${channel}`, { rateLimitFirst: 2, delayMs: 0 });
    yield* dispatch(api, yield* message(channel, "hello"));
    const replied = yield* eventually(ledger(discord, `channel:${channel}`), written);
    expect(replied.attempts.map((attempt) => attempt.outcome)).toEqual([
      "rate-limited",
      "rate-limited",
      "written",
    ]);
    expect(replied.messages).toMatchObject([{ content: "answer: hello" }]);
  }),
);

test(
  "the shop's tools act for the customer the user names: a refund goes through the gateway once",
  Effect.gen(function* () {
    const { api, discord, payments } = yield* stack;
    const before = (yield* refunds(payments, "ch_1001")).length;
    const channel = yield* snowflake;
    yield* dispatch(api, yield* message(channel, "where is order o-1001?"));
    yield* eventually(ledger(discord, `channel:${channel}`), written);
    yield* dispatch(api, yield* message(channel, "i am c-ada"));
    yield* eventually(ledger(discord, `channel:${channel}`), (current) => written(current, 2));
    const refund = yield* message(channel, "refund o-1001 2000");
    yield* Effect.all([dispatch(api, refund), dispatch(api, refund)]);
    const replies = yield* eventually(ledger(discord, `channel:${channel}`), (current) =>
      written(current, 3),
    );
    expect(replies.messages.map((posted) => posted.content)).toEqual([
      "lookup_order: no order o-1001",
      "set_customer: acting for customer c-ada",
      expect.stringMatching(/^refund_order: refunded 2000 cents \(re_\d+\)$/u),
    ]);
    expect((yield* refunds(payments, "ch_1001")).length).toBe(before + 1);
    const state = yield* eventually(inspect(api, channel), (current) => current.tasks.length === 0);
    expect(state.ticket).toMatchObject({ ticketId: channel, customerId: "c-ada" });
  }),
);

test(
  "once the user names the customer, an order they describe is found without its ID",
  Effect.gen(function* () {
    const { api, discord } = yield* stack;
    const channel = yield* snowflake;
    // Before the user says who they are, the list asks for the customer.
    yield* dispatch(api, yield* message(channel, "my keyboard arrived broken"));
    yield* eventually(ledger(discord, `channel:${channel}`), written);
    yield* dispatch(api, yield* message(channel, "i am c-ada"));
    yield* eventually(ledger(discord, `channel:${channel}`), (current) => written(current, 2));
    yield* dispatch(api, yield* message(channel, "my keyboard arrived broken"));
    const replies = yield* eventually(ledger(discord, `channel:${channel}`), (current) =>
      written(current, 3),
    );
    expect(replies.messages.map((posted) => posted.content)).toEqual([
      "list_orders: no customer yet: ask who the customer is first",
      "set_customer: acting for customer c-ada",
      expect.stringMatching(
        /^list_orders: o-1001: Mechanical keyboard, shipped, total 12900 cents, refunded \d+, placed \d{4}-\d{2}-\d{2}$/u,
      ),
    ]);
    const state = yield* eventually(inspect(api, channel), (current) => current.tasks.length === 0);
    expect(state.transcript).toContain(
      "tool list_orders: no customer yet: ask who the customer is first",
    );
  }),
);

test(
  "open_ticket posts the ticket, starts its thread, and the bot answers every message there for the customer",
  Effect.gen(function* () {
    const { api, discord } = yield* stack;
    const channel = yield* snowflake;
    yield* dispatch(api, yield* message(channel, "i am c-grace"));
    yield* eventually(ledger(discord, `channel:${channel}`), written);
    yield* dispatch(api, yield* message(channel, "open a ticket about my order o-2001"));
    const posted = yield* eventually(ledger(discord, `channel:${channel}`), (current) =>
      written(current, 3),
    );
    const announcement = posted.messages.find((each) => each.content.startsWith("🎫"));
    expect(announcement?.content).toBe("🎫 Ticket: my order o-2001");
    const threadId = announcement?.id ?? "";
    // A thread started from a message has the message's ID.
    const thread = yield* eventually(ledger(discord, `thread:${threadId}`), (current) =>
      current.attempts.some((attempt) => attempt.outcome === "written"),
    );
    expect(thread.attempts).toMatchObject([{ kind: "thread", outcome: "written" }]);
    const welcomed = yield* eventually(ledger(discord, `channel:${threadId}`), written);
    expect(welcomed.messages[0]?.content).toMatch(/^Ticket opened\./u);

    // In the thread, no mention is needed, and the ticket's customer came along.
    const asked = yield* message(threadId, "where is order o-2001", { mention: false });
    expect(yield* dispatch(api, asked)).toEqual(ACCEPTED);
    const answered = yield* eventually(ledger(discord, `channel:${threadId}`), (current) =>
      written(current, 2),
    );
    expect(answered.messages[1]?.content).toMatch(/^lookup_order: o-2001: /u);
    const state = yield* eventually(
      inspect(api, threadId),
      (current) => current.tasks.length === 0,
    );
    expect(state.channel?.ticket).toEqual({ issue: "my order o-2001" });
    expect(state.ticket).toMatchObject({ ticketId: threadId, customerId: "c-grace" });
    expect(state.transcript[0]).toBe(
      "user: [ticket opened about: my order o-2001]\n[ada] where is order o-2001",
    );

    // A ticket's thread does not open another.
    yield* dispatch(
      api,
      yield* message(threadId, "open a ticket about something else", { mention: false }),
    );
    const refused = yield* eventually(ledger(discord, `channel:${threadId}`), (current) =>
      written(current, 3),
    );
    expect(refused.messages[2]?.content).toBe(
      "open_ticket: refused: this thread is already a ticket",
    );
  }),
);

test(
  "two people asking at once in one channel each get their own answer",
  Effect.gen(function* () {
    const { api, discord } = yield* stack;
    const channel = yield* snowflake;
    const first = yield* message(channel, "first question", { author: "ada" });
    const second = yield* message(channel, "second question", { author: "grace" });
    yield* Effect.all([dispatch(api, first), dispatch(api, second)], { concurrency: 2 });
    const replied = yield* eventually(ledger(discord, `channel:${channel}`), (current) =>
      written(current, 2),
    );
    expect(replied.messages.map((posted) => [posted.replyTo, posted.content]).toSorted()).toEqual(
      [
        [first.id, "answer: first question"],
        [second.id, "answer: second question"],
      ].toSorted(),
    );
    const state = yield* eventually(inspect(api, channel), (current) => current.tasks.length === 0);
    expect(state.transcript.filter((line) => line.startsWith("user:")).toSorted()).toEqual([
      "user: [ada] first question",
      "user: [grace] second question",
    ]);
  }),
);

test(
  "a reminder sleeps on the alarm through evictions, and a post cut off mid-flight is not posted twice",
  Effect.gen(function* () {
    const { api, discord } = yield* stack;
    const channel = yield* snowflake;
    yield* dispatch(api, yield* message(channel, "remind me in 6 seconds to stretch"));
    const confirmed = yield* eventually(ledger(discord, `channel:${channel}`), written);
    expect(confirmed.messages[0]?.content).toMatch(/^set_reminder: reminder set for \d{4}-/u);
    // Only the reminder is left: it sleeps, holding no invocation, and the alarm sits at its deadline.
    const asleep = yield* eventually(
      inspect(api, channel),
      (current) =>
        current.tasks.length === 1 &&
        current.tasks[0]?.state === "sleeping" &&
        current.alarm === current.tasks[0]?.until,
    );
    expect(asleep.tasks[0]?.kind).toBe("discord.reminder");
    // Discord records the post, then answers four seconds later.
    yield* injectFaults(discord, `channel:${channel}`, { rateLimitFirst: 0, delayMs: 4_000 });
    // Evicted: from here on, only the alarm starts the object again.
    yield* crash(api, channel);
    yield* eventually(
      ledger(discord, `channel:${channel}`),
      (current) => reminders(current).length > 0,
    );
    // Killed while Discord holds the answer: the alarm restarts the object, which posts again with the same nonce.
    yield* crash(api, channel);
    const posted = yield* eventually(
      ledger(discord, `channel:${channel}`),
      (current) => reminders(current).length > 1,
    );
    expect(reminders(posted).map((attempt) => attempt.outcome)).toEqual(["written", "duplicate"]);
    expect(reminders(posted)[0]?.nonce).toBe(reminders(posted)[1]?.nonce);
    expect(posted.messages.map((each) => each.content)).toContain("⏰ Reminder: stretch");
    expect(posted.messages.filter((each) => each.content.startsWith("⏰"))).toHaveLength(1);
    yield* eventually(inspect(api, channel), (current) => current.tasks.length === 0);
  }),
);
