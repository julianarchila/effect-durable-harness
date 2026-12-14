/**
 * The support app's agent: the shop's `Support` extension (`@effect-durable-harness/example-shop/Support`) under
 * `SupportHarness`, with the model this deployment uses.
 */
import type * as Agent from "@effect-durable-harness/core/Agent";
import * as Harness from "@effect-durable-harness/core/Harness";
import type { ModelRef } from "@effect-durable-harness/core/Models";
import { Support } from "@effect-durable-harness/example-shop/Support";
import * as Context from "effect/Context";

/** The model every ticket of this deployment uses: Gemini, or the fake model in tests. */
export class SupportModel extends Context.Service<SupportModel, { readonly ref: ModelRef }>()(
  "@effect-durable-harness/example-cloudflare-support/server/agent/support/SupportModel",
) {}

export const SupportHarness = Harness.make("support", { extensions: [Support] });

/** The agent every ticket's conversation starts with. */
export const supportAgent = (model: ModelRef): Agent.AgentChange => ({
  model,
  thinkingLevel: "off",
  extensions: [Support],
});
