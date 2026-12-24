# @effect-durable-harness/sandbox

A sandbox for a Session's tools: a `bash` tool whose commands outlive restarts, and programs that call your tools.

```sh
npm install @effect-durable-harness/sandbox @effect-durable-harness/core effect
```

```ts
import * as SandboxTools from "@effect-durable-harness/sandbox/Tools";

export const Sandbox = SandboxTools.extension({
  environment: "Python 3.12 with pandas. No internet.",
  // Programs call these. A tool with `callers: ["tools"]` is hidden from the model.
  tools: [ListSensors, SaveReport],
});
```

- `Tools`: the extension, and `bash` alone for an agent that composes its own.
- `Sandbox`: the Session's sandbox for your own code. `forCall` in a tool, `forSession` in the host (uploads, downloads), `destroy` when the Session is deleted.
- `Bridge`: answers the calls of programs. The host serves it.
- `SandboxProvider` and `Posix`: to add a platform. `Posix.handle` needs only a function that runs a program to its end.
- `Memory`: sandboxes for tests, with no container.

Every conversation of a Session shares its sandbox. The image needs `sh`, `python3` and `setsid`, and an init such as `tini` as its first process, or ended commands stay as zombies.

On Cloudflare, use [`@effect-durable-harness/sandbox-cloudflare`](https://github.com/julianarchila/effect-durable-harness/tree/main/packages/sandbox-cloudflare).
