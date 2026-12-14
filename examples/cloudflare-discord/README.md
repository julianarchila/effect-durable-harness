# Discord: a durable agent you talk to

A Discord bot you just talk to: no slash commands. It answers when you mention it in a channel, when you DM it, and every message in a ticket thread it opened. Each channel, thread or DM is one `Channel` Durable Object, whose conversation everyone there shares.

The agent has the shop's support tools from [`examples/shop`](../shop), the same ones [`cloudflare-support`](../cloudflare-support) uses: `list_orders`, `lookup_order`, `refund_order` (through the payment gateway) and `escalate`. Once the user names the customer, the agent finds the order they describe ("my keyboard arrived broken") with `list_orders`, and asks for an order ID only when several fit. It also sets reminders and opens ticket threads.

> [!WARNING]
> **The customer is whoever the user says they are.** `set_customer` takes the customer ID the user states in the chat ("I am c-ada") and the shop's tools act for that customer, refunds included. This is a demo with a seeded fake shop. A real bot must tie the Discord user to a customer it has verified, for example with a link the customer opens while signed in to the shop.

## What it shows

| Pattern                 | Where                                                              | What effect-durable-harness provides                                                                                                                                                                                                                                                                                                                                                        |
| ----------------------- | ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A long-lived connection | `Gateway` (`src/server/Gateway.ts`)                                | Nothing. One Durable Object holds the Gateway WebSocket. It stores the session ID, the resume URL and the last sequence number, and an alarm every 30 seconds reopens a socket the object lost. `RESUME` replays what Discord sent meanwhile.                                                                                                                                               |
| Idempotent intake       | `Channel.receive` (`src/server/Channel.ts`)                        | The message is admitted under `message:<id>`, checked with `submissionByRequest` in the same commit that creates its `Reply` task. A message the Gateway delivers again, as `RESUME` may, gets `duplicate` and creates nothing.                                                                                                                                                             |
| Reporter                | `Reply` (`src/server/agent/tasks/reply.ts`)                        | It shows "typing…", submits the message, awaits the answer and posts it as a reply. A `429` waits at least Discord's `retry_after`, and a `5xx` backs off. Both waits are durable sleeps (`sleepUntil`).                                                                                                                                                                                    |
| Tools that create tasks | `set_reminder`, `open_ticket` (`src/server/agent/discord.live.ts`) | The `Reminder` and `OpenTicket` tasks are created in the commit that records the call's result, so `replay: "safe"` holds. A rerun of the call finds it done.                                                                                                                                                                                                                               |
| Phases with checkpoints | `OpenTicket` (`src/server/agent/tasks/open-ticket.ts`)             | Three writes, one phase each: post the ticket, start a thread from that post, welcome the customer in it. A restart resumes at the phase it was in. The thread is recorded in the bot's KV before it is started, so its first message is never ignored.                                                                                                                                     |
| Durable sleep           | `Reminder` (`src/server/agent/tasks/reminder.ts`)                  | `sleepUntil(dueAt)` ends the phase holding no invocation. The object's alarm sits at the deadline, and the object may be evicted meanwhile.                                                                                                                                                                                                                                                 |
| Shared extension        | `Support` (`examples/shop/src/Support.ts`)                         | The harness takes the shop's extension next to its own: `Harness.make("discord", { extensions: [Discord, Support] })`. Its `Ticket` document is per conversation, so each channel or thread is a ticket.                                                                                                                                                                                    |
| External system         | `DiscordRest` (`src/server/DiscordRest.ts`)                        | Nothing. Discord makes the repeats harmless: each post carries a `nonce` with `enforce_nonce`, and a second thread start on the same message fails with code `160004`, which counts as started. A reply's nonce is the message's ID; a reminder's and a ticket's are drawn when the call runs. Both are unique across channels, because Discord scopes nonces to the bot, not to a channel. |

The write comes before the commit that records it, so a crash between the two writes again. Discord returns the first message for a nonce it has seen, but it remembers nonces for a few minutes only, so a crash followed by a restart hours later could post twice.

Messages that arrive while the agent is answering another are submitted with `whenBusy: "followUp"`, so each gets an answer of its own, in order. The model's text is sent with `allowed_mentions: { parse: [] }`, so it cannot ping `@everyone` or a role. Answers are cut to Discord's 2,000 characters.

## Layout

- `src/server/Api.ts`: the bot's Worker, which hosts the objects.
  - `POST /gateway/connect`: opens the Gateway's socket and keeps it open. Call it once after a deploy.
  - `GET /gateway`: whether the socket is open, and why it closed for good, if it did (a bad token, a missing intent).
  - With `DISCORD_DEBUG_ROUTES=true` only, since a channel ID is no secret but its transcript is:
    - `POST /gateway/dispatch`: handles a `MESSAGE_CREATE` as if the socket delivered it. The tests use it.
    - `GET /channels/:id`: the object's transcript, tasks, documents and alarm. The call wakes the object.
    - `POST /channels/:id/crash`: resets the object, as an eviction does.
- `src/server/Gateway.ts`: the WebSocket and the filter: the bot answers DMs, mentions and ticket threads, and ignores bots and system messages.
- `src/server/Channel.ts`: the object (`Host.agent` and `agent.start`) and its methods.
- `src/server/Directory.ts`: the bot's KV, which records ticket threads.
- `src/server/DiscordRest.ts`: the bot's writes, to `discord.com` or to the fake.
- `src/server/agent/`: the extension, its tools, its document and its tasks.
- `src/fake/FakeDiscord.ts`: the fake Discord API the tests deploy, with a `FakeLedger` object per channel or thread. It records posts and thread starts, deduplicates by nonce, and can answer `429` or answer late on purpose.

## Set up a bot

1. In the [Discord Developer Portal](https://discord.com/developers/applications), create an application. Note its application ID and create a bot token under **Bot**. On the same page, turn on **Message Content Intent**: without it, the bot sees no text in messages that do not mention it, and the Gateway closes with `4014`.
2. Put them in Doppler as `DISCORD_APPLICATION_ID` and `DISCORD_BOT_TOKEN`, next to `GOOGLE_GENERATIVE_AI_API_KEY`.
3. Deploy: `doppler run -- bunx alchemy deploy --stage <stage> --no-input --yes`. Then `curl -X POST <api url>/gateway/connect`, and `curl <api url>/gateway` until `connected` is `true`.
4. Invite the bot with the `bot` scope and the **View Channels**, **Send Messages**, **Send Messages in Threads**, **Create Public Threads** and **Read Message History** permissions (`309237713920`).
5. Mention it: `@bot I am c-ada`, then `@bot my keyboard arrived broken`. The shop's seeded customers are `c-ada` (orders `o-1001` and `o-1002`) and `c-grace` (`o-2001`).

## Configuration

These are read when the Worker starts, and Alchemy binds them from the deploying shell.

| Variable                       | Default                    | Meaning                                                          |
| ------------------------------ | -------------------------- | ---------------------------------------------------------------- |
| `DISCORD_APPLICATION_ID`       | required                   | The application's ID, which is also the bot's user ID            |
| `DISCORD_BOT_TOKEN`            | required                   | The bot's token, for the Gateway and posts. Not read by the fake |
| `DISCORD_API`                  | `discord`                  | `fake` for the fake API the tests deploy                         |
| `DISCORD_GATEWAY_URL`          | `wss://gateway.discord.gg` | Where the Gateway connects first                                 |
| `DISCORD_MODEL`                | Gemini                     | `faux` for the fake model the tests use                          |
| `GOOGLE_GENERATIVE_AI_API_KEY` | none                       | From Doppler. Without it, the fake model is used                 |
| `DISCORD_KEEP_ALIVE_MS`        | host default (30 s)        | Alarm keep-alive while a channel has active work                 |
| `DISCORD_DEBUG_ROUTES`         | `false`                    | Enables the dispatch, inspect and crash routes                   |

## Tests

`bun run test` deploys the bot's Worker, the shop's payment gateway and the fake Discord API on local workerd, with the fake model and a 1 s keep-alive. Messages go in through `POST /gateway/dispatch`; the WebSocket itself is verified on a deployed stage only. The fake model answers `answer: <text>`, and calls a tool for `remind me in <n> seconds to <text>`, `i am <customer>`, `open a ticket about <issue>`, `where is order <id>`, `refund <id> <cents>`, `my <item>` (`list_orders`, then the one order that names the item) and `human`. It runs eight flows:

1. A mention delivered twice at once, and once more after the answer, is one question and one reply, with the message's ID as the nonce.
2. Messages that do not mention the bot, messages from bots and empty mentions are ignored. A DM is answered without a mention.
3. Discord rate-limits the first two posts. The task waits durably and posts again.
4. A lookup before the user names a customer finds nothing. After `i am c-ada`, a refund delivered twice goes through the payment gateway once.
5. `my keyboard arrived broken` before the user names a customer gets "no customer yet". After `i am c-ada`, the same message finds `o-1001` through `list_orders`, without its ID.
6. `open_ticket` posts the ticket, starts its thread and welcomes the customer there. A message in the thread is answered without a mention, for the customer named in the channel. A second ticket inside the thread is refused.
7. Two people write at once in one channel. Each gets a reply of their own.
8. A reminder sleeps on the alarm and survives an eviction. Then the object is killed while Discord holds the post's response. After the restart, it posts again with the same nonce, and Discord keeps one message.
