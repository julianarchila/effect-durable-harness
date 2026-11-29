# @effect-durable-harness/delta

Immutable JSON revisions and the operation batches between them. `@effect-durable-harness/core` stores its documents as these batches and streams them to clients.

```sh
npm install @effect-durable-harness/delta effect
```

## Example

```ts
import { Delta } from "@effect-durable-harness/delta";

const before = { title: "Draft", tags: ["a"] };
const after = { title: "Draft v2", tags: ["a", "b"] };

const ops = Delta.diff(before, after);
const next = Delta.applyImmutableUnsafe(before, ops); // equal to `after`
```

`Delta.applyImmutable` returns a `Result` instead of throwing. `Tracker` records the batches of a value as you edit it, and `Wire` encodes them for a stream.

See the [repository README](https://github.com/julianarchila/effect-durable-harness#readme) for the rest of the framework.
