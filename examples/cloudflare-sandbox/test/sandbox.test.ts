import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Test from "@alchemy.run/test/Vitest";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import { expect } from "vitest";
import type { SessionStatus } from "../src/SandboxSession.ts";

/**
 * The sandbox on a Cloudflare Container (local workerd + Docker by default; `ALCHEMY_TEST_DEV=0` deploys): commands
 * and Python programs in the Session's container, whose tool calls reach the object through the intercepted bridge.
 */
process.env["SANDBOX_BRIDGE_SECRET"] ??= "example-test-secret";
const { default: Stack } = await import("../alchemy.run.ts");

const { test, beforeAll, afterAll, deploy, destroy } = Test.make({
  providers: Cloudflare.providers(),
  state: Alchemy.localState(),
  dev: process.env["ALCHEMY_TEST_DEV"] !== "0",
});

const stack = beforeAll(deploy(Stack), { timeout: 600_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 300_000 });

const base = (url: string) => url.replace(/\/+$/u, "");
let sessions = 0;
const sessionName = (label: string) => `${label}-${process.pid}-${sessions++}`;

const request = <A>(make: () => HttpClientRequest.HttpClientRequest) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client.execute(make()).pipe(
      Effect.flatMap(HttpClientResponse.filterStatusOk),
      // A fresh deployment, and a container's first start, can fail for a while.
      Effect.retry({ schedule: Schedule.spaced("1 second"), times: 60 }),
    );
    // SAFETY: the Worker answers the method's JSON result.
    return (yield* response.json) as A;
  }).pipe(Effect.orDie);

const submit = (url: string, name: string, text: string) =>
  request(() =>
    HttpClientRequest.post(`${base(url)}/session/${name}/submit`).pipe(
      HttpClientRequest.bodyText(text),
    ),
  );

const status = (url: string, name: string) =>
  request<SessionStatus>(() => HttpClientRequest.get(`${base(url)}/session/${name}`));

const crash = (url: string, name: string) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    yield* client.execute(HttpClientRequest.post(`${base(url)}/session/${name}/crash`));
  }).pipe(Effect.orDie);

/** Polls the status every second, at most `times` times, until `done`. */
const eventually = (
  url: string,
  name: string,
  done: (current: SessionStatus) => boolean,
  times = 120,
) =>
  status(url, name).pipe(
    Effect.repeat({ schedule: Schedule.spaced("1 second"), until: done, times }),
  );

const settled = (count: number) => (current: SessionStatus) =>
  current.results.length >= count && current.tasks.length === 0;

test(
  "runs a shell command in the Session's container",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("bash");
    yield* submit(url, name, "bash:echo hello from $(uname -s) && python3 -c 'print(6*7)'");
    const current = yield* eventually(url, name, settled(1));
    expect(current.results[0]).toMatchObject({ isError: false });
    expect(current.results[0]?.text).toBe("hello from Linux\n42\n\n[exit code 0]");
  }),
  { timeout: 300_000 },
);

const SUM = `from harness_tools import tools
total, page = 0, 1
while page is not None:
    r = tools.get_readings(sensor="t1", page=page)
    total += sum(r["values"])
    page = r["next"]
note = tools.save_note(text=f"total {total}")
print(f"total={total} note={note['key']}")`;

test(
  "a Python program calls the harness's tools through the intercepted bridge, each once",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("program");
    yield* submit(url, name, `python:${SUM}`);
    const current = yield* eventually(url, name, settled(1));
    expect(current.results[0]?.text).toMatch(/^total=129 note=\d+:note\n\n\[exit code 0\]$/u);
    expect(current.results[0]?.details).toMatchObject({ calls: 4, status: "exited" });
    expect(current.notes).toEqual([
      { key: expect.stringMatching(/^\d+:note$/u), text: "total 129" },
    ]);
  }),
  { timeout: 300_000 },
);

const SLOW = `import time
from harness_tools import tools
tools.get_readings(sensor="t1", page=3)
time.sleep(10)
note = tools.save_note(text="after the restart")
print("note=" + note["key"])`;

test(
  "a program whose object restarts never runs a tool twice and never hangs the call",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("restart");
    yield* submit(url, name, `python:${SLOW}`);
    // Parked once the first call is answered: the program sleeps in the container, the call holds nothing.
    yield* eventually(url, name, (current) =>
      current.tasks.some((task) => task.kind === "core.tool" && task.state === "sleeping"),
    );
    yield* crash(url, name);
    const current = yield* eventually(url, name, settled(1));
    const text = current.results[0]?.text ?? "";
    // Which one happens is the platform's: whether the container outlives the object's restart.
    yield* Effect.log("restart outcome", { text, notes: current.notes });
    if (text.startsWith("note=")) {
      expect(text).toMatch(/^note=\d+:note\n\n\[exit code 0\]$/u);
      expect(current.notes.map((note) => note.text)).toEqual(["after the restart"]);
    } else {
      expect(text).toContain("The sandbox lost this process");
      expect(current.notes).toEqual([]);
    }
  }),
  { timeout: 300_000 },
);

test(
  "a command longer than the keep-alive parks the call; its exit wakes the object",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("long");
    yield* submit(url, name, "bash:sleep 45; echo done");
    const current = yield* eventually(url, name, settled(1), 180);
    expect(current.results[0]?.text).toBe("done\n\n[exit code 0]");
  }),
  { timeout: 300_000 },
);
