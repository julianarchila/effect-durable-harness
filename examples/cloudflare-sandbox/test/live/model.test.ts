// The transcripts are a test artifact for people to read, written once per trial.
// @effect-diagnostics-next-line nodeBuiltinImport:off
import { mkdirSync, writeFileSync } from "node:fs";
import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Test from "@alchemy.run/test/Vitest";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Schedule from "effect/Schedule";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import { expect } from "vitest";
import { expected } from "../../src/agent.ts";
import type { SessionStatus } from "../../src/SandboxSession.ts";

/**
 * A real model (Gemini 4 Hydrogen) on local workerd with Docker: a task it can only do by writing a program that
 * calls the sensor tools through the bridge (they are not offered to the model). Each trial's transcript is written
 * to `$SANDBOX_LIVE_OUT` (default `/tmp/sandbox-live`). Opt-in: `doppler run -- bun run test:live`.
 */
const apiKey = process.env["GOOGLE_GENERATIVE_AI_API_KEY"];
process.env["SANDBOX_MODEL"] = "gemini";
const variant = (process.env["SANDBOX_TOOLS"] ??= "code-mode");
process.env["SANDBOX_BRIDGE_SECRET"] ??= "example-live-secret";
const out = process.env["SANDBOX_LIVE_OUT"] ?? "/tmp/sandbox-live";
const trials = Number(process.env["SANDBOX_LIVE_TRIALS"] ?? "3");
const { default: Stack } = await import("../../alchemy.run.ts");

const { test, beforeAll, afterAll, deploy, destroy } = Test.make({
  providers: Cloudflare.providers(),
  state: Alchemy.localState(),
  dev: true,
});

const stack = beforeAll(deploy(Stack), { timeout: 600_000 });
afterAll.skipIf(!!process.env.NO_DESTROY)(destroy(Stack), { timeout: 300_000 });

const TASK =
  "For every temperature sensor in the building, compute the average and the maximum over all of its readings " +
  "(every page). File one report with save_report that lists each sensor's average and maximum with 2 decimals " +
  "and names the sensor with the highest average. Then tell me which sensor is the hottest.";

const base = (url: string) => url.replace(/\/+$/u, "");

const request = <A>(make: () => HttpClientRequest.HttpClientRequest) =>
  Effect.gen(function* () {
    const client = yield* HttpClient.HttpClient;
    const response = yield* client
      .execute(make())
      .pipe(
        Effect.flatMap(HttpClientResponse.filterStatusOk),
        Effect.retry({ schedule: Schedule.spaced("1 second"), times: 60 }),
      );
    // SAFETY: the Worker answers the method's JSON result.
    return (yield* response.json) as A;
  }).pipe(Effect.orDie);

/** The run ended: no live task, and the last message is the model's answer. */
const finished = (current: SessionStatus) =>
  current.tasks.length === 0 &&
  current.transcript.at(-1)?.role === "assistant" &&
  (current.transcript.at(-1)?.toolCalls?.length ?? 0) === 0;

for (let trial = 1; trial <= trials; trial++) {
  test.skipIf(apiKey === undefined)(
    `trial ${trial}: the model writes a program that reads every sensor and files one report`,
    Effect.gen(function* () {
      const { url } = yield* stack;
      const name = `live-${variant}-${process.pid}-${trial}`;
      const started = yield* Clock.currentTimeMillis;
      yield* request(() =>
        HttpClientRequest.post(`${base(url)}/session/${name}/submit`).pipe(
          HttpClientRequest.bodyText(TASK),
        ),
      );
      const current = yield* request<SessionStatus>(() =>
        HttpClientRequest.get(`${base(url)}/session/${name}`),
      ).pipe(
        Effect.repeat({ schedule: Schedule.spaced("2 seconds"), until: finished, times: 240 }),
      );
      const wallMs = (yield* Clock.currentTimeMillis) - started;

      const truth = expected();
      const assistant = current.transcript.filter((entry) => entry.role === "assistant");
      const calls = assistant.flatMap((entry) => entry.toolCalls ?? []);
      const report = current.notes.map((note) => note.text).join("\n---\n");
      const summary = {
        trial,
        model: "gemini-4-hydrogen",
        variant,
        listedTools: calls.some((call) => JSON.stringify(call.arguments).includes("--list")),
        wallMs,
        modelTurns: assistant.length,
        toolCalls: calls.map((call) => call.name),
        sandboxRuns: current.results.map((result) => ({
          isError: result.isError,
          details: result.details,
          output: result.text.slice(0, 2000),
        })),
        reports: current.notes.length,
        hottestExpected: truth.hottest,
        hottestInReport: report.includes(truth.hottest),
        hottestInAnswer: (assistant.at(-1)?.text ?? "").includes(truth.hottest),
        statsInReport: truth.stats.map((stat) => ({
          sensor: stat.sensor,
          avg: stat.avg.toFixed(2),
          // Either rounding of a half: Python's float formatting, or half-up by hand.
          avgFound:
            report.includes(stat.avg.toFixed(2)) ||
            report.includes((Math.round(stat.avg * 100 + 1e-9) / 100).toFixed(2)),
          max: stat.max.toFixed(2),
          maxFound: report.includes(stat.max.toFixed(2)) || report.includes(stat.max.toFixed(1)),
        })),
        tokens: {
          input: assistant.reduce((sum, entry) => sum + (entry.usage?.input ?? 0), 0),
          output: assistant.reduce((sum, entry) => sum + (entry.usage?.output ?? 0), 0),
        },
        transcript: current.transcript,
        report,
      };
      yield* Effect.sync(() => {
        mkdirSync(out, { recursive: true });
        // @effect-diagnostics-next-line globalJsonInEffect:off
        writeFileSync(`${out}/trial-${trial}.json`, `${JSON.stringify(summary, null, 2)}\n`);
      });

      expect(current.notes.length).toBe(1);
      expect(summary.hottestInReport).toBe(true);
      expect(summary.hottestInAnswer).toBe(true);
    }),
    { timeout: 600_000 },
  );
}
