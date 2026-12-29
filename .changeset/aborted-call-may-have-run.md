---
"@effect-durable-harness/core": minor
---

A tool call's result says how far the call got when it was aborted. One aborted while it ran ends with diagnostic code `interrupted`, not `aborted`, and the model reads that it "was aborted and may have partially run"; one aborted before it ran, or while parked, keeps the code `aborted` and says so. An `afterTool` hook that recognizes an abort by the code `aborted` must also accept `interrupted`; the task's outcome is still `aborted`.
