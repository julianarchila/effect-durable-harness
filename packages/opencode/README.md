# @effect-durable-harness/opencode

The `Models` service of `@effect-durable-harness/core`, implemented on [`@opencode/ai`](https://www.npmjs.com/package/@opencode/ai).

```sh
npm install @effect-durable-harness/opencode @opencode/ai@2.2.5 effect
```

## Example

`OpencodeModels.layer` serves the models you list. You supply the metadata the kernel reads, such as the context window and the prices.

```ts
import * as OpencodeModels from "@effect-durable-harness/opencode/OpencodeModels";
import { Google } from "@opencode/ai/providers";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";

const gemini = (apiKey: string): OpencodeModels.OpencodeModel => ({
  provider: "google",
  id: "gemini-3.8-flash",
  api: "opencode-ai:gemini",
  model: Google.configure({ apiKey }).model("gemini-3.8-flash"),
  contextWindow: 1_048_576,
  maxTokens: 65_536,
  reasoning: true,
  input: ["text", "image"],
  cost: { input: 0.3, output: 2.5, cacheRead: 0.03, cacheWrite: 0 },
});

export const ModelsLive = (apiKey: string) =>
  OpencodeModels.layer([gemini(apiKey)]).pipe(Layer.provide(FetchHttpClient.layer));
```

## One copy of `effect`

`@opencode/ai` pins its own `effect` version, so your install ends up with two copies of `effect`. Override it to the version your project uses.

npm, in `package.json`:

```json
{
  "overrides": {
    "effect": "$effect"
  }
}
```

Bun, in `package.json`:

```json
{
  "overrides": {
    "effect": "4.1.4"
  }
}
```

pnpm, in `pnpm-workspace.yaml`. pnpm 11 and later ignore the `pnpm` field of `package.json`.

```yaml
overrides:
  effect: 4.1.4
```

After the override, `npm ls effect` and `pnpm why effect` list a single version.

See the [repository README](https://github.com/julianarchila/effect-durable-harness#readme) for the rest of the framework.
