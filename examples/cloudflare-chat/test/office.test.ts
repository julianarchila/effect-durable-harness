import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Test from "@alchemy.run/test/Vitest";
import { FileId } from "@effect-durable-harness/core/Message";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { expect } from "vitest";
import { ROOT_CONVERSATION_ID } from "../src/protocol.ts";
import {
  connect,
  createSession,
  eventually,
  jsonOf,
  request,
  requestId,
  resultOf,
  transcript,
  watch,
} from "./support.ts";

/**
 * The chat's sandbox on local workerd and Docker, with the fake model: files in and out of the container through
 * the session's store, programs
 * that call the billing tools, and a deleted session.
 */
process.env["CHAT_MODEL"] = "faux";
const { default: Stack } = await import("./alchemy.run.ts");

const { test, beforeAll, afterAll, deploy, destroy } = Test.make({
  providers: Cloudflare.providers(),
  state: Alchemy.localState(),
  dev: true,
});

const stack = beforeAll(deploy(Stack), { timeout: 600_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 300_000 });

const FileAnswer = Schema.Struct({
  id: Schema.String,
  name: Schema.String,
  mediaType: Schema.String,
  size: Schema.Number,
});
const fileOf = (body: Uint8Array) =>
  Schema.decodeUnknownSync(Schema.fromJsonString(FileAnswer))(new TextDecoder().decode(body));

/** Stores a file of the session through the API, as the web app does; answers its reference. */
const upload = (url: string, session: string, name: string, content: Uint8Array) =>
  Effect.gen(function* () {
    const stored = yield* request(
      url,
      session,
      "PUT",
      `/files?name=${encodeURIComponent(name)}`,
      content,
    );
    expect(stored.status).toBe(200);
    return fileOf(stored.body);
  });

/**
 * Sends `prompt` to the fake model in `session`, naming `files`; answers its reply to the tool the prompt calls
 * (`bash:`, `read:` or `send:`).
 */
const ask = (url: string, session: string, prompt: string, files: ReadonlyArray<string> = []) =>
  Effect.gen(function* () {
    const ada = yield* connect(url, session, "Ada");
    yield* watch(ada, ROOT_CONVERSATION_ID);
    const before = transcript(ada.view(ROOT_CONVERSATION_ID)).length;
    ada.send({
      type: "submit",
      requestId: requestId("prompt"),
      conversationId: ROOT_CONVERSATION_ID,
      content: prompt,
      files: files.map((file) => FileId.make(file)),
    });
    const reply = yield* eventually(
      () =>
        transcript(ada.view(ROOT_CONVERSATION_ID))
          .slice(before)
          .find((line) => /^assistant: (bash|read_file|send_file):/u.test(line)),
      120,
    );
    ada.close();
    return reply;
  });

/** Has the fake model run `command` in a new session; answers the session and the reply. */
const run = (url: string, command: string) =>
  Effect.gen(function* () {
    const session = yield* createSession(url);
    return { session, reply: yield* ask(url, session, `bash:${command}`) };
  });

/** Every byte value, over the size an argument of a command holds. */
const binary = Uint8Array.from({ length: 300_000 }, (_, index) => (index * 7) % 256);

test(
  "an attached file reaches the sandbox byte for byte, and a file a command leaves there comes back",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const session = yield* createSession(url);
    const data = yield* upload(url, session, "my data.bin", binary);
    expect(data).toMatchObject({
      name: "my data.bin",
      mediaType: "application/octet-stream",
      size: 300_000,
    });
    // The prompt names the file by its ID; the command finds it under `/files`.
    const copied = yield* ask(url, session, "bash:wc -c < '{file1}' && cp '{file1}' copy.bin", [
      data.id,
    ]);
    expect(copied).toContain("300000");
    // The agent gives the copy back: `send_file` stores it, and the API serves it from the store.
    const sent = yield* ask(url, session, "send:/workspace/copy.bin");
    const id = /Sent \[file (\S+): copy\.bin/u.exec(sent)?.[1] ?? "";
    expect(id).not.toBe("");
    expect(id).not.toBe(data.id);
    const copy = yield* request(url, session, "GET", `/files/${id}`);
    expect(copy.status).toBe(200);
    expect(Buffer.from(copy.body).equals(Buffer.from(binary))).toBe(true);
    expect((yield* request(url, session, "GET", "/files/file_nothing")).status).toBe(404);
    // Another session finds nothing under the same ID.
    const other = yield* createSession(url);
    expect((yield* request(url, other, "GET", `/files/${id}`)).status).toBe(404);
    // A prompt that names a file the session lacks is refused.
    const ada = yield* connect(url, other, "Ada");
    const refused = requestId("prompt");
    ada.send({
      type: "submit",
      requestId: refused,
      conversationId: ROOT_CONVERSATION_ID,
      content: "look",
      files: [FileId.make(id)],
    });
    expect(yield* resultOf(ada, refused)).toMatchObject({ ok: false, error: { code: "invalid" } });
    ada.close();
    // Deleting the session deletes its files.
    expect((yield* request(url, session, "DELETE", "")).status).toBe(204);
    const gone = yield* request(url, session, "GET", `/files/${id}`).pipe(
      Effect.filterOrFail((response) => response.status === 404),
      Effect.retry({ schedule: Schedule.spaced("200 millis"), times: 20 }),
    );
    expect(gone.status).toBe(404);
  }),
  { timeout: 300_000 },
);

test(
  "the model reads a text file a person attached, and an image the agent drew",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const session = yield* createSession(url);
    const notes = yield* upload(
      url,
      session,
      "notes.txt",
      new TextEncoder().encode("line one\nline two\n"),
    );
    expect(notes.mediaType).toBe("text/plain");
    const read = yield* ask(url, session, "read:{file1}", [notes.id]);
    expect(read).toContain("line one\nline two");
    // A file made in the sandbox is read by its path: it is stored, and the result holds its reference.
    yield* ask(
      url,
      session,
      "bash:printf '\\211PNG\\r\\n\\032\\n\\0\\0\\0\\rIHDR\\0\\0\\0\\4\\0\\0\\0\\4\\10\\6\\0\\0\\0' > chart.png",
    );
    const seen = yield* ask(url, session, "read:/workspace/chart.png");
    expect(seen).toMatch(/\[file \S+: chart\.png \(image\/png, 29 bytes\)\]/u);
    yield* request(url, session, "DELETE", "");
  }),
  { timeout: 300_000 },
);

const BILLING = `python3 - <<'PY'
from harness_tools import ToolError, tools
customer = tools.find_customer(email="ap@blueharbor.example")
rate = tools.get_exchange_rate(currency="GBP", date="2026-03-02")["usd_per_unit"]
print(tools.create_invoice(customer_id=customer["id"], amount_usd=round(100 * rate, 2), concept="Late fee"))
for call in (lambda: tools.get_exchange_rate(currency="GBP", date="2026-03-01"), lambda: tools.create_invoice(customer_id="C-101")):
    try:
        call()
    except ToolError as e:
        print("error:", e)
PY`;

test(
  "a program calls the billing tools; a deleted session forgets its invoices",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const { session, reply } = yield* run(url, BILLING);
    expect(reply).toContain("{'invoice_id': 'INV-001'}");
    expect(reply).toContain("error: No rate is published for GBP on 2026-03-01");
    expect(reply).toContain("amount_usd: Missing key");
    expect(reply).toContain("Signature: tools.create_invoice(customer_id: str, amount_usd: float");
    const invoices = yield* request(url, session, "GET", "/invoices");
    expect(jsonOf(invoices.body)).toMatchObject([
      { id: "INV-001", customer_id: "C-102", concept: "Late fee" },
    ]);
    expect((yield* request(url, session, "DELETE", "")).status).toBe(204);
    // The deleted object resets right after it answered: a request in that moment is cut.
    const after = yield* request(url, session, "GET", "/invoices").pipe(
      Effect.filterOrFail((response) => response.status === 200),
      Effect.retry({ schedule: Schedule.spaced("200 millis"), times: 20 }),
    );
    expect(jsonOf(after.body)).toEqual([]);
  }),
  { timeout: 300_000 },
);
