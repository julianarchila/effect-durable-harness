// The trials are written for people to read, one JSON file each.
// @effect-diagnostics-next-line nodeBuiltinImport:off
import { mkdirSync, writeFileSync } from "node:fs";
import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Test from "@alchemy.run/test/Vitest";
import type { AssistantMessage, Message } from "@effect-durable-harness/core/Message";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import { expect } from "vitest";
import { Invoices, ROOT_CONVERSATION_ID, withAttachments } from "../src/protocol.ts";
import {
  type Client,
  connect,
  createSession,
  eventually,
  jsonOf,
  request,
  requestId,
  watch,
} from "../test/support.ts";
import { type Outcome, TASKS, type Task } from "./tasks.ts";

/**
 * How well a real model does office work with the chat's sandbox and tools: it gets files and a request as a person
 * would send them, and the outcome is checked (`tasks.ts`). A wrong outcome is a result, not a failure of the run.
 *
 *     CHAT_MODEL=gemini-helium doppler run --preserve-env=CHAT_MODEL -- bun run eval
 *
 * `EVAL_TRIALS` (3) is how often each task runs, `EVAL_TASKS` picks some by name, `EVAL_CONCURRENCY` (4) is how many
 * run at once, and `EVAL_OUT` (`/tmp/chat-eval`) is where each trial is written.
 */
const model = process.env["CHAT_MODEL"] ?? "gemini-3.8-flash";
const trials = Number(process.env["EVAL_TRIALS"] ?? "3");
const concurrency = Number(process.env["EVAL_CONCURRENCY"] ?? "4");
const out = `${process.env["EVAL_OUT"] ?? "/tmp/chat-eval"}/${model}`;
const only = process.env["EVAL_TASKS"]?.split(",");
const { default: Stack } = await import("../test/alchemy.run.ts");

const { test, beforeAll, afterAll, deploy, destroy } = Test.make({
  providers: Cloudflare.providers(),
  state: Alchemy.localState(),
  // A stage per model, so several can run at the same time.
  stage: `eval-${model.replaceAll(".", "-")}`,
  dev: true,
});

const stack = beforeAll(deploy(Stack), { timeout: 600_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 300_000 });

const messagesOf = (client: Client): ReadonlyArray<Message> =>
  (client.view(ROOT_CONVERSATION_ID)?.entries ?? []).flatMap((entry) => entry.model ?? []);

const textOf = (message: Message): string =>
  message.role === "system"
    ? ""
    : Predicate.isString(message.content)
      ? message.content
      : message.content.flatMap((part) => (part.type === "text" ? [part.text] : [])).join("");

const isAssistant = (message: Message): message is AssistantMessage => message.role === "assistant";
const callsOf = (message: AssistantMessage) =>
  message.content.flatMap((part) => (part.type === "toolCall" ? [part] : []));

/** The answer to the `turn`th message, once the model has no more tools to call. */
const answered = (client: Client, turn: number): AssistantMessage | undefined => {
  const messages = messagesOf(client);
  const last = messages.at(-1);
  return last !== undefined &&
    isAssistant(last) &&
    callsOf(last).length === 0 &&
    messages.filter((message) => message.role === "user").length === turn
    ? last
    : undefined;
};

const runTrial = Effect.fnUntraced(function* (url: string, task: Task, trial: number) {
  const session = yield* createSession(url);
  const files = yield* Effect.promise(task.files);
  for (const [name, content] of Object.entries(files)) {
    const uploaded = yield* request(url, session, "PUT", `/files/${name}`, content);
    expect(uploaded.status).toBe(204);
  }
  const client = yield* connect(url, session, "Marta");
  yield* watch(client, ROOT_CONVERSATION_ID);
  const started = yield* Clock.currentTimeMillis;
  const answers: Array<string> = [];
  for (const [index, turn] of task.turns.entries()) {
    client.send({
      type: "submit",
      requestId: requestId("eval"),
      conversationId: ROOT_CONVERSATION_ID,
      content: index === 0 ? withAttachments(turn, Object.keys(files)) : turn,
    });
    const answer = yield* eventually(() => answered(client, index + 1), 480);
    answers.push(textOf(answer));
  }
  const wallMs = (yield* Clock.currentTimeMillis) - started;
  const messages = messagesOf(client);
  client.close();

  const assistant = messages.filter(isAssistant);
  const calls: Record<string, number> = {};
  for (const call of assistant.flatMap(callsOf)) calls[call.name] = (calls[call.name] ?? 0) + 1;
  const issued = jsonOf((yield* request(url, session, "GET", "/invoices")).body);
  const invoices = yield* Effect.orDie(Schema.decodeUnknownEffect(Invoices)(issued));
  const outcome: Outcome = {
    answers,
    invoices,
    calls,
    file: (name) =>
      Effect.runPromise(
        request(url, session, "GET", `/files/${name}`).pipe(
          Effect.map((response) => (response.status === 200 ? response.body : undefined)),
          Effect.provide(FetchHttpClient.layer),
        ),
      ),
  };
  const checks = yield* Effect.promise(() => task.check(outcome));
  yield* request(url, session, "DELETE", "");
  const total = (read: (message: AssistantMessage) => number) =>
    assistant.reduce((all, message) => all + read(message), 0);
  const result = {
    model,
    task: task.name,
    trial,
    correct: Object.values(checks).every(Boolean),
    checks,
    wallMs,
    modelTurns: assistant.length,
    calls,
    failedCalls: messages.filter((message) => message.role === "toolResult" && message.isError)
      .length,
    tokens: {
      input: total(
        (message) => message.usage.input + message.usage.cacheRead + message.usage.cacheWrite,
      ),
      cached: total((message) => message.usage.cacheRead),
      output: total((message) => message.usage.output),
    },
    cost: total((message) => message.usage.cost.total),
    invoices,
    messages: messages.filter((message) => message.role !== "system"),
  };
  yield* Effect.sync(() => {
    // @effect-diagnostics-next-line globalJsonInEffect:off
    writeFileSync(`${out}/${task.name}-${trial}.json`, JSON.stringify(result, null, 2));
  });
  yield* Effect.log(`${model} ${task.name} ${trial}`, { correct: result.correct, checks, wallMs });
  return result;
});

test(
  `${model} does the office tasks`,
  Effect.gen(function* () {
    const { url } = yield* stack;
    yield* Effect.sync(() => mkdirSync(out, { recursive: true }));
    const runs = TASKS.filter((task) => only?.includes(task.name) ?? true).flatMap((task) =>
      Array.from({ length: trials }, (_, index) => ({ task, trial: index + 1 })),
    );
    const results = yield* Effect.forEach(
      runs,
      ({ task, trial }) =>
        // One that never answered is reported, and does not stop the others.
        Effect.catchCause(runTrial(url, task, trial), (cause) =>
          Effect.as(Effect.logError(`${model} ${task.name} ${trial} did not finish`, cause), null),
        ),
      { concurrency },
    );
    expect(results.filter((result) => result === null)).toHaveLength(0);
  }),
  { timeout: 3_600_000 },
);
