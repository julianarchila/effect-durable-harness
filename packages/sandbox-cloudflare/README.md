# @effect-durable-harness/sandbox-cloudflare

Runs the sandbox of [`@effect-durable-harness/sandbox`](https://github.com/julianarchila/effect-durable-harness/tree/main/packages/sandbox) on Cloudflare Containers, deployed with Alchemy. Each Session's Durable Object has one container, with no internet.

```sh
npm install @effect-durable-harness/sandbox-cloudflare @effect-durable-harness/sandbox @effect-durable-harness/cloudflare @effect-durable-harness/core effect alchemy @alchemy.run/cloudflare @effect/sql-sqlite-do
```

## Setup

`ChatHarness` is a `Harness.make(...)` declaration that lists the extension from `@effect-durable-harness/sandbox/Tools`, and `ModelsLive` provides its `Models`. The object owns the container, answers its programs and deletes it with the Session:

```ts
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as CloudflareSandbox from "@effect-durable-harness/sandbox-cloudflare/CloudflareSandbox";
import * as Bridge from "@effect-durable-harness/sandbox/Bridge";
import * as Sandbox from "@effect-durable-harness/sandbox/Sandbox";
import { SandboxError } from "@effect-durable-harness/sandbox/SandboxProvider";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ChatHarness, ModelsLive } from "./agent.ts";

export class Box extends Cloudflare.Container<Box>()("Box", {
  schedulingPolicy: "durable_object",
  context: `${import.meta.dirname}/../container`,
}) {}

interface SessionMethods {
  readonly bridge: (
    request: Bridge.BridgeRequest,
  ) => Effect.Effect<Bridge.BridgeOk, Bridge.BridgeError>;
  readonly destroy: () => Effect.Effect<void, Host.AgentError | SandboxError>;
}

export class Session extends Cloudflare.DurableObject<Session, SessionMethods>()("Session", {
  errors: [...Host.errors, ...Bridge.errors, SandboxError],
}) {}

export const SessionLive = Session.make(
  Effect.gen(function* () {
    const box = yield* Box;
    const agent = yield* Host.agent(
      ChatHarness.layer().pipe(Layer.provideMerge(CloudflareSandbox.layer(box))),
    );
    return Effect.gen(function* () {
      const host = yield* agent.start;
      yield* host.harness.ensureRoot().pipe(Effect.orDie);
      return host.methods<SessionMethods>({
        bridge: (request) => Bridge.serve(request).pipe(Effect.provideContext(host.context)),
        destroy: () => host.destroy(Sandbox.destroy),
      });
    });
  }),
).pipe(Layer.provide(ModelsLive));
```

Programs reach the object through the Worker, whose `fetch` hands it their requests:

```ts
const sessions = yield * Session;
const bridge = yield * CloudflareSandbox.serve(sessions);
return {
  fetch: Effect.flatMap(HttpServerRequest, (request) =>
    CloudflareSandbox.isBridgeRequest(request) ? bridge : app,
  ),
};
```

`container/Dockerfile` needs `sh`, `python3`, `setsid` and an init:

```dockerfile
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*
ENTRYPOINT ["tini", "--"]
CMD ["sleep", "infinity"]
```

Containers start as `standard-1` and stop after 30 idle minutes; `CloudflareSandbox.layer(box, { instance, idleTimeout })` changes both. A container that stops loses its files.

[`examples/cloudflare-sandbox`](https://github.com/julianarchila/effect-durable-harness/tree/main/examples/cloudflare-sandbox) is the smallest complete app, and [`examples/cloudflare-chat`](https://github.com/julianarchila/effect-durable-harness/tree/main/examples/cloudflare-chat) works on Excel files.
