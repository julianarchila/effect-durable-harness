# @effect-durable-harness/sandbox

A sandbox for a Session's tools: a `bash` tool whose commands outlive restarts, and programs that call your tools.

```sh
npm install @effect-durable-harness/sandbox @effect-durable-harness/core effect
```

```ts
import * as SandboxTools from "@effect-durable-harness/sandbox/SandboxTools";

export const Sandbox = SandboxTools.extension({
  environment: "Python 3.12 with pandas. No internet.",
  // Programs call these. A tool with `callers: ["tools"]` is hidden from the model.
  tools: [ListSensors, SaveReport],
});
```

- `SandboxTools`: the extension, and `bash` alone for an agent that composes its own.
- `Sandbox`: the Session's sandbox for your own code. `forCall` in a tool, `forSession` in the host (uploads, downloads), `destroy` when the Session is deleted. `read` and `write` move a file of any size as a stream.
- `SandboxFiles`: joins the sandbox and [`@effect-durable-harness/files`](https://github.com/julianarchila/effect-durable-harness/tree/main/packages/files). With its extension beside `SandboxTools.extension()` and `Files.extension()`, a file of the conversation is at `/files/<id>/<name>` once a command names `/files/<id>`, and `read_file` and `send_file` take the absolute path of a file the model made in the sandbox. `place` and `capture` are the two moves, for your own tools.

Every conversation of a Session shares its sandbox. The image needs `sh`, `python3` and `setsid`, and an init such as `tini` as its first process, or ended commands stay as zombies.

On Cloudflare, use [`CloudflareSandbox`](https://github.com/julianarchila/effect-durable-harness/tree/main/packages/cloudflare#sandbox) from `@effect-durable-harness/cloudflare`.

## Unstable modules

These may change in any release, and are marked `@stability unstable`:

- `SandboxProvider`, `Posix` and `Bridge`: to add a platform. `Posix.make` needs only a function that runs a program to its end; the platform serves `Bridge`, which answers the calls of programs.
- `testing/MemorySandbox`: sandboxes for tests, with no container.
