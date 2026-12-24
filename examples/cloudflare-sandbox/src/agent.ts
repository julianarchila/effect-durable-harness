/**
 * The example's agent: `bash` over the Session's sandbox, whose programs call the sensor tools. The model
 * never sees those tools (`callers: ["tools"]`): it reaches them by writing a program.
 */
import * as Harness from "@effect-durable-harness/core/Harness";
import * as SandboxTools from "@effect-durable-harness/sandbox/SandboxTools";
import * as Effect from "effect/Effect";
import { ExampleModel } from "./model.ts";
import { GetSensorReadings, ListSensors, SaveReport } from "./sensors.ts";

export const Sandbox = SandboxTools.extension({
  tools: [ListSensors, GetSensorReadings, SaveReport],
  checkAfter: "20 seconds",
});

export const ExampleHarness = Harness.make("sandbox-example", { extensions: [Sandbox] });

/** A new conversation's agent: the example's model, with the sandbox. */
export const defaultAgent = Effect.map(Effect.service(ExampleModel), (model) => ({
  model: model.ref,
  extensions: [Sandbox],
}));
