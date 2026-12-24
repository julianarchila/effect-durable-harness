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

## Sandbox

`CloudflareSandbox` gives each Session a Cloudflare Container, with no internet, for the tools of [`@effect-durable-harness/sandbox`](https://github.com/julianarchila/effect-durable-harness/tree/main/packages/sandbox). List `SandboxTools.extension(...)` in the harness; the object owns the container, answers its programs and deletes it with the Session:

```ts
import * as Cloudflare from "@alchemy.run/cloudflare";
import * as CloudflareSandbox from "@effect-durable-harness/cloudflare/CloudflareSandbox";
import * as Host from "@effect-durable-harness/cloudflare/Host";
import * as Sandbox from "@effect-durable-harness/sandbox/Sandbox";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ChatHarness, ModelsLive } from "./agent.ts";

export class Box extends Cloudflare.Container<Box>()("Box", {
  schedulingPolicy: "durable_object",
  context: `${import.meta.dirname}/../container`,
}) {}

export interface SessionMethods extends CloudflareSandbox.Methods {
  readonly destroy: () => Effect.Effect<void, Host.AgentError | Sandbox.SandboxError>;
}

export class Session extends Cloudflare.DurableObject<Session, SessionMethods>()("Session", {
  errors: [...Host.errors, ...CloudflareSandbox.errors],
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
        ...CloudflareSandbox.methods(host),
        destroy: () => host.destroy(Sandbox.destroy),
      });
    });
  }),
).pipe(Layer.provide(ModelsLive));
```

Programs reach the object through the Worker, so its `fetch` goes through `route`:

```ts
import { compatibility } from "@effect-durable-harness/cloudflare";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

const app = Effect.succeed(HttpServerResponse.text("Hello"));

export default class Api extends Cloudflare.Worker<Api>()(
  "Api",
  { main: import.meta.url, compatibility: compatibility() },
  Effect.gen(function* () {
    const sessions = yield* Session;
    return { fetch: yield* CloudflareSandbox.route(sessions, app) };
  }).pipe(Effect.provide(SessionLive)),
) {}
```

The image needs `sh`, `python3`, `setsid` and an init:

```dockerfile
FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends tini && rm -rf /var/lib/apt/lists/*
ENTRYPOINT ["tini", "--"]
CMD ["sleep", "infinity"]
```

Containers start as `standard-1` and stop after 30 idle minutes, which loses their files; `CloudflareSandbox.layer(box, { instance, idleTimeout })` changes both. [`examples/cloudflare-sandbox`](https://github.com/julianarchila/effect-durable-harness/tree/main/examples/cloudflare-sandbox) is the smallest complete app.

## Files

`R2FileStore` is the Session's [`FileStore`](https://github.com/julianarchila/effect-durable-harness/tree/main/packages/files) on R2. One bucket serves every Session: each keeps its files under its object's id.

```ts
import * as R2FileStore from "@effect-durable-harness/cloudflare/R2FileStore";
import * as FileStore from "@effect-durable-harness/files/FileStore";

export const Uploads = Cloudflare.R2.Bucket("Uploads");

export const SessionLive = Session.make(
  Effect.gen(function* () {
    const bucket = yield* Cloudflare.R2.ReadWriteBucket(Uploads);
    const agent = yield* Host.agent(
      ChatHarness.layer().pipe(Layer.provideMerge(R2FileStore.layer(bucket))),
    );
    return Effect.gen(function* () {
      const host = yield* agent.start;
      return host.methods<SessionMethods>({ destroy: () => host.destroy(FileStore.destroy) });
    });
  }),
).pipe(Layer.provide(Cloudflare.R2.ReadWriteBucketBinding));
```

A Worker reaches the same files without waking the object, for an upload or a download:

```ts
const upload = (name: string) =>
  FileHttp.upload().pipe(
    Effect.provideService(
      FileStore.FileStore,
      R2FileStore.make(bucket, { prefix: sessions.idFromName(name).toString() }),
    ),
  );
```

A file is one object, with its name and type as the object's metadata. One whose length is known (`size`, or a request's `Content-Length`) streams to R2 as it arrives. One of unknown length is read 5 MiB at a time: a plain `put` when it fits in one piece, a multipart upload otherwise.

## More

[`examples/cloudflare-chat`](https://github.com/julianarchila/effect-durable-harness/tree/main/examples/cloudflare-chat) adds tools, a session socket and a React client. See the [repository README](https://github.com/julianarchila/effect-durable-harness#readme) for more.
