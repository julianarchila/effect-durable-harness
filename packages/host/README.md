# @effect-durable-harness/host

The engine-neutral host of `@effect-durable-harness/core`. On the server, `Host` runs a harness inside a Durable Object and serves its session socket. In the browser, `SessionClient` and `@effect-durable-harness/host/react` connect to that socket. To run on Cloudflare, use `@effect-durable-harness/cloudflare`, which binds `Host` to Cloudflare.

```sh
npm install @effect-durable-harness/host effect alchemy
```

Install `react` too if you use `@effect-durable-harness/host/react`.

## Example

A browser client that watches the root conversation and sends a prompt:

```ts
import * as SessionClient from "@effect-durable-harness/host/SessionClient";

const ROOT = 1; // the root conversation's ID

const client = SessionClient.make({ url: "/api/sessions/demo" });
const root = client.conversation(ROOT);
root.subscribe(() => console.log(root.get().status, root.get().view));

SessionClient.run(client.submit(ROOT, "Hello"));
```

A prompt can name files. The browser stores each one first and sends its ID; the socket's `files` option answers the references (`None` when the Session lacks one, which refuses the prompt), so a client's word for a file is never taken:

```ts
// Server: with `@effect-durable-harness/files`, and a `FileStore` in the agent's Layer.
Host.socket({ connection, accept, files: (_connection, ids) => FileStore.resolve(ids) });

// Browser
Effect.runFork(
  Effect.gen(function* () {
    const file = yield* FileClient.upload("/api/sessions/demo/files", picked);
    return yield* client.submit(ROOT, "Summarize it", { files: [file] });
  }),
);
```

`ConversationState` gives each entry its `files`, and a watched conversation's `sending` lists a prompt's until it is answered. A socket without the option refuses a prompt that names files.

Importing the browser modules (`SessionClient`, `ConversationState`, `SessionProtocol`, `View`, `react`) does not add the host to your bundle.

See the [repository README](https://github.com/julianarchila/effect-durable-harness#readme) for the server side and the examples.
