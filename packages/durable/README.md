# @effect-durable-harness/core

The kernel of effect-durable-harness. A `Harness` runs an agent's conversations over an `AgentStorage` and commits every model request and tool call before the next step starts. It imports nothing from Cloudflare, Alchemy or any other runtime.

```sh
npm install @effect-durable-harness/core effect
```

## Example

This runs one turn in memory, with a fake model that calls the `greet` tool and then answers.

```ts
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import * as Harness from "@effect-durable-harness/core/Harness";
import * as MemoryAgentStorage from "@effect-durable-harness/core/MemoryAgentStorage";
import * as FauxModel from "@effect-durable-harness/core/testing/FauxModel";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

const Greet = AgentTool.make("greet", {
  description: "Greet someone by name.",
  parameters: Schema.Struct({ name: Schema.String }),
  execute: ({ name }) => Effect.succeed(AgentTool.text(`Hello, ${name}!`)),
});

const Chat = Extension.make("chat", { tools: [Greet] });
const ChatHarness = Harness.make("chat", { extensions: [Chat] });

const program = Effect.gen(function* () {
  const model = yield* FauxModel.Test;
  yield* model.push(FauxModel.toolCall("greet", { name: "Ada" }), FauxModel.text("Done."));

  const harness = yield* Harness.Harness;
  const root = yield* harness.ensureRoot({ agent: { model: FauxModel.ref, extensions: [Chat] } });
  const submission = yield* root.submit({ type: "input", content: "Greet Ada" });
  yield* submission.await;
});

program.pipe(
  Effect.provide(
    ChatHarness.layer().pipe(
      Layer.provideMerge(Layer.mergeAll(MemoryAgentStorage.layer, FauxModel.layer)),
    ),
  ),
  Effect.runPromise,
);
```

In production, `SqlAgentStorage` replaces `MemoryAgentStorage` and `@effect-durable-harness/opencode` provides `Models`. `@effect-durable-harness/cloudflare` runs the harness in a Durable Object.

See the [repository README](https://github.com/julianarchila/effect-durable-harness#readme) for tasks, documents and the hosts.
