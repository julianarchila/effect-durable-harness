# @effect-durable-harness/cloudflare

Runs a `@effect-durable-harness/core` harness in a Cloudflare Durable Object, deployed with Alchemy. The object's SQLite is the harness storage, and its alarm resumes work after an eviction or a deploy.

```sh
npm install @effect-durable-harness/cloudflare @effect-durable-harness/core effect alchemy @alchemy.run/cloudflare @effect/sql-sqlite-do
```

## Example

`ChatHarness` is a `Harness.make(...)` declaration from `@effect-durable-harness/core`, and `ModelsLive` provides its `Models`:

```ts
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ChatHarness, ModelsLive } from "./agent.ts";

export class Session extends Cloudflare.DurableObject<Session, {}>()("Session", {
  errors: Host.errors,
}) {}

export const SessionLive = Session.make(
  Effect.gen(function* () {
    const agent = yield* Host.agent(ChatHarness.layer());
    return Effect.gen(function* () {
      const host = yield* agent.start;
      yield* host.harness.ensureRoot().pipe(Effect.orDie);
      return host.methods();
    });
  }),
).pipe(Layer.provide(ModelsLive));
```

[`examples/cloudflare-chat`](https://github.com/julianarchila/effect-durable-harness/tree/main/examples/cloudflare-chat) adds tools, a session socket and a React client. See the [repository README](https://github.com/julianarchila/effect-durable-harness#readme) for more.
