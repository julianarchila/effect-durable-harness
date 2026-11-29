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

Importing the browser modules (`SessionClient`, `ConversationState`, `SessionProtocol`, `View`, `react`) does not add the host to your bundle.

See the [repository README](https://github.com/julianarchila/effect-durable-harness#readme) for the server side and the examples.
