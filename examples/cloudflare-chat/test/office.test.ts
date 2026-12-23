import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Test from "@alchemy.run/test/Vitest";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import { expect } from "vitest";
import { ROOT_CONVERSATION_ID, withAttachments } from "../src/protocol.ts";
import {
  connect,
  createSession,
  eventually,
  jsonOf,
  request,
  requestId,
  transcript,
  watch,
} from "./support.ts";

/**
 * The chat's sandbox on local workerd and Docker, with the fake model: files in and out of the container, programs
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

/** Has the fake model run `command` in a new session, with `files` attached; answers the session and the reply. */
const run = (url: string, command: string, files: Record<string, Uint8Array> = {}) =>
  Effect.gen(function* () {
    const session = yield* createSession(url);
    for (const [name, content] of Object.entries(files)) {
      const uploaded = yield* request(
        url,
        session,
        "PUT",
        `/files/${encodeURIComponent(name)}`,
        content,
      );
      expect(uploaded.status).toBe(204);
    }
    const ada = yield* connect(url, session, "Ada");
    yield* watch(ada, ROOT_CONVERSATION_ID);
    ada.send({
      type: "submit",
      requestId: requestId("prompt"),
      conversationId: ROOT_CONVERSATION_ID,
      content: withAttachments(`bash:${command}`, Object.keys(files)),
    });
    const reply = yield* eventually(
      () =>
        transcript(ada.view(ROOT_CONVERSATION_ID)).find((line) =>
          line.startsWith("assistant: bash:"),
        ),
      120,
    );
    ada.close();
    return { session, reply };
  });

/** Every byte value, over the size an argument of a command holds. */
const binary = Uint8Array.from({ length: 300_000 }, (_, index) => (index * 7) % 256);

test(
  "an uploaded file reaches the shell's directory byte for byte, and what a command leaves there comes back",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const { session, reply } = yield* run(
      url,
      "wc -c < 'my data.bin' && cp 'my data.bin' copy.bin",
      {
        "my data.bin": binary,
      },
    );
    expect(reply).toContain("300000");
    const listed = yield* request(url, session, "GET", "/files");
    expect(jsonOf(listed.body)).toEqual([
      { name: "copy.bin", size: 300_000 },
      { name: "my data.bin", size: 300_000 },
    ]);
    const copy = yield* request(url, session, "GET", "/files/copy.bin");
    expect(Buffer.from(copy.body).equals(Buffer.from(binary))).toBe(true);
    expect((yield* request(url, session, "GET", "/files/nothing.bin")).status).toBe(404);
    expect((yield* request(url, session, "GET", "/files/..%2Fsecret")).status).toBe(400);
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
