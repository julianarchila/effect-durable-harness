import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Test from "@alchemy.run/test/Vitest";
import * as Effect from "effect/Effect";
import { expect } from "vitest";
import type { SessionStatus } from "../src/protocol.ts";
import { readings } from "../src/sensors.ts";
import { abort, crash, destroySession, eventually, status, submit } from "./support.ts";

/**
 * The sandbox on a Cloudflare Container (local workerd + Docker by default; `ALCHEMY_TEST_DEV=0` deploys): `bash`
 * commands in the Session's container, and Python programs whose tool calls reach the object through the
 * intercepted bridge.
 */
const { default: Stack } = await import("../alchemy.run.ts");

const { test, beforeAll, afterAll, deploy, destroy } = Test.make({
  providers: Cloudflare.providers(),
  state: Alchemy.localState(),
  dev: process.env["ALCHEMY_TEST_DEV"] !== "0",
});

const stack = beforeAll(deploy(Stack), { timeout: 600_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 300_000 });

let sessions = 0;
const sessionName = (label: string) => `${label}-${process.pid}-${sessions++}`;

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

/** A Python program, as the model would send it to `bash`. */
const python = (code: string) => `bash:python3 - <<'PY'\n${code}\nPY`;

const MAX = `from harness_tools import tools
values, page = [], 1
while page is not None:
    r = tools.get_sensor_readings(sensor="boiler", page=page)
    values += r["readings"]
    page = r["next_page"]
report = tools.save_report(title="boiler", body=f"max {max(values)}")
print(f"{len(values)} readings, report {report['id']}")`;

test(
  "a Python program calls the harness's tools through the intercepted bridge, each once",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("program");
    yield* submit(url, name, python(MAX));
    const current = yield* eventually(url, name, settled(1));
    const count = readings("boiler").length;
    expect(current.results[0]?.text).toMatch(
      new RegExp(`^${count} readings, report \\d+:report\\n\\n\\[exit code 0\\]$`, "u"),
    );
    expect(current.results[0]?.details).toMatchObject({ status: "exited", exitCode: 0 });
    expect(current.reports).toEqual([
      {
        id: expect.stringMatching(/^\d+:report$/u),
        title: "boiler",
        body: `max ${Math.max(...readings("boiler"))}`,
      },
    ]);
  }),
  { timeout: 300_000 },
);

const SLOW = `import time
from harness_tools import tools
tools.get_sensor_readings(sensor="attic", page=1)
time.sleep(10)
report = tools.save_report(title="attic", body="after the restart")
print("report=" + report["id"])`;

test(
  "a program whose object restarts never runs a tool twice and never hangs the call",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("restart");
    yield* submit(url, name, python(SLOW));
    // Parked once the first call is answered: the program sleeps in the container, the call holds nothing.
    yield* eventually(url, name, (current) =>
      current.tasks.some((task) => task.kind === "core.tool" && task.state === "sleeping"),
    );
    yield* crash(url, name);
    const current = yield* eventually(url, name, settled(1));
    const text = current.results[0]?.text ?? "";
    // Which one happens is the platform's: whether the container outlives the object's restart.
    yield* Effect.log("restart outcome", { text, reports: current.reports });
    if (text.startsWith("report=")) {
      expect(text).toMatch(/^report=\d+:report\n\n\[exit code 0\]$/u);
      expect(current.reports.map((report) => report.body)).toEqual(["after the restart"]);
    } else {
      expect(text).toContain("The sandbox lost this process");
      expect(current.reports).toEqual([]);
    }
  }),
  { timeout: 300_000 },
);

const ERRORS = `from harness_tools import ToolError, call, tools
try:
    tools.get_sensor_readings(sensor="nope", page=1)
except ToolError as e:
    print("failed:", e)
try:
    call("bash", {"command": "true"})
except ToolError as e:
    print("refused:", e)`;

test(
  "a tool's failure and a tool the run did not admit reach the program as ToolError",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("errors");
    yield* submit(url, name, python(ERRORS));
    const current = yield* eventually(url, name, settled(1));
    expect(current.results[0]?.text).toBe(
      "failed: No page 1 of sensor nope\nrefused: No tool bash for this process\n" +
        "The tools are: list_sensors, get_sensor_readings, save_report\n\n[exit code 0]",
    );
  }),
  { timeout: 300_000 },
);

test(
  "a command longer than the keep-alive parks the call; its exit wakes the object",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("long");
    yield* submit(url, name, "bash:sleep 45; echo done");
    const current = yield* eventually(url, name, settled(1), { times: 180 });
    expect(current.results[0]?.text).toBe("done\n\n[exit code 0]");
  }),
  { timeout: 300_000 },
);

test(
  "a command that kills its own runner ends the call at the next check",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("killed");
    yield* submit(url, name, "bash:echo before; kill -9 0");
    const current = yield* eventually(url, name, settled(1));
    expect(current.results[0]?.text).toBe("before\n\n[exit code -1]");
  }),
  { timeout: 300_000 },
);

test(
  "aborting a call ends its command, while it starts and once it runs",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("abort");
    // The container is up, so the first abort meets the command and not the container's start.
    yield* submit(url, name, "bash:true");
    yield* eventually(url, name, settled(1));
    yield* submit(url, name, "bash:sleep 301");
    yield* eventually(
      url,
      name,
      (current) => current.tasks.some((task) => task.kind === "core.tool"),
      { every: "50 millis" },
    );
    yield* abort(url, name);
    yield* submit(url, name, "bash:sleep 302");
    yield* eventually(url, name, (current) =>
      current.tasks.some((task) => task.kind === "core.tool" && task.state === "sleeping"),
    );
    yield* Effect.sleep("2 seconds");
    yield* abort(url, name);
    // A first look finds the second command if nothing ended it; `[3]` keeps the look from finding itself.
    yield* submit(url, name, "bash:sleep 1; pgrep -f 'sleep [3]0' || echo none");
    const current = yield* eventually(url, name, settled(4));
    expect(current.results.slice(1, 3).map((result) => result.isError)).toEqual([true, true]);
    expect(current.results[3]?.text).toBe("none\n\n[exit code 0]");
  }),
  { timeout: 300_000 },
);

test(
  "destroying a Session ends its work and its container, and leaves nothing behind",
  Effect.gen(function* () {
    const { url } = yield* stack;
    const name = sessionName("destroy");
    yield* submit(url, name, "bash:echo kept > /workspace/kept; cat /workspace/kept");
    yield* eventually(url, name, settled(1));
    yield* submit(url, name, "bash:sleep 300");
    yield* eventually(url, name, (current) =>
      current.tasks.some((task) => task.kind === "core.tool" && task.state === "sleeping"),
    );
    yield* destroySession(url, name);
    // The reset follows the answer.
    yield* Effect.sleep("2 seconds");
    expect(yield* status(url, name)).toMatchObject({ results: [], tasks: [], transcript: [] });
    // The name starts over, in a new container.
    yield* submit(url, name, "bash:ls /workspace/kept || pgrep -f 'sleep 300' || echo empty");
    const current = yield* eventually(url, name, settled(1));
    expect(current.results[0]?.text).toContain("empty");
  }),
  { timeout: 300_000 },
);
