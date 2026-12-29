---
"@effect-durable-harness/core": minor
---

A context edit can keep only the text of a model response that its reader received: `{ target, action: "keep", text }`, beside `omit` and `replace`. It works on a response that was aborted, which the model otherwise forgets, and on a complete one that was cut off or never delivered. The kernel derives the message: tool calls that ran stay with their results, those that never ran go, and so does provider replay data that no longer holds. The transcript keeps the original. Written as any edit, for example after an abort: `conversation.submit({ type: "write", entry: { kind: "app.received", edits: [{ target, action: "keep", text }] } })`. A target that is not a visible model response is rejected with `CommitRejected` (`NotFound`, or the new reason `InvalidEdit`). A write queued behind a run is now checked when it is submitted, its `model` and `replace` messages included; before, an invalid one failed the run that placed it.
