# @effect-durable-harness/files

Files for an agent: a store for a Session's files, the files a model reads in each request, and the tools that read and deliver them.

```sh
npm install @effect-durable-harness/files @effect-durable-harness/core effect
```

```ts
import * as Files from "@effect-durable-harness/files/Files";

export const ChatHarness = Harness.layer({ extensions: [Files.extension()] });
// The agent's layer provides a `FileStore`: `FileStore.layerMemory` in a test, `R2FileStore.layer(bucket)` on Cloudflare.
```

A transcript holds a file by reference, `{ type: "file", file: FileRef }`, and the store holds its bytes. Store the bytes first, then submit the reference:

```ts
Effect.gen(function* () {
  const file = yield* store.put({ name: "report.pdf", content: bytes });
  yield* conversation.submit({
    type: "input",
    content: [
      { type: "text", text: "Summarize it" },
      { type: "file", file },
    ],
  });
});
```

- `Files`: the extension. Before each request its loader sends a model what it can read of each file: the bytes of an image or a PDF, the text of a small text file, or one line that names the file. Old files give way to new ones (`budget`). `read_file` and `send_file` are its tools; `loader`, `readFile` and `sendFile` are the parts, for an agent that composes its own.
- `FileStore`: the service. `put` (idempotent with `idempotencyKey`, as a webhook that repeats needs), `get`, `read`, `remove` and `destroy`. `resolve` turns the IDs a client sends into references read from the store, or none when it lacks one.
- `FileHttp`: `upload` and `download`, handlers an application mounts behind its own authorization.
- `FileClient`: `upload` for the browser, which sends a file to that route and answers its reference.

A file never fails a request: one the model cannot read, one too large or one that is gone becomes a line that says so. A file's type is read from its bytes, and a sender's word counts only where they do not say.

`send_file` sends nothing itself. Its result records the delivery (`SendFileDetails`): a UI shows it from the transcript, and a messaging channel sends it from an `afterTool` hook, with the call's ID as its idempotency key.

On Cloudflare, use [`R2FileStore`](https://github.com/julianarchila/effect-durable-harness/tree/main/packages/cloudflare#files) from `@effect-durable-harness/cloudflare`.

## Unstable modules

These may change in any release, and are marked `@stability unstable`:

- `FileStore.make`, `FileStoreBackend` and `makeMemoryBackend`: to add a platform, which implements an object under a key: its bytes, with a name and a type as metadata.
- `testing/FileStoreConformance`: what every store does, as cases a platform runs against its own backend.
