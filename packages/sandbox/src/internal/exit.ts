import * as Signal from "@effect-durable-harness/core/Signal";
import * as Schema from "effect/Schema";

/** The process ended: sent once, under `EXIT_KEY`, by the sandbox that started it. */
export const ExitSignal = Signal.make("sandbox.exit", {
  version: 1,
  schema: Schema.Struct({ exitCode: Schema.Number }),
});

export const EXIT_KEY = "exit";
