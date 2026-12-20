---
"@effect-durable-harness/core": minor
---

A tool call can admit nested calls from outside: it declares which tools outside callers may run under it with `ToolContext.admit`, and the host runs one with `Harness.executeTool(parent, name, args, { key })`, which returns the nested call's handle while the parent is live and not settling, parked or running.
