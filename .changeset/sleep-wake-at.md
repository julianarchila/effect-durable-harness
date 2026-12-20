---
"@effect-durable-harness/core": minor
---

A sleep takes `wakeAt` beside `until` (`Task.sleep`, `AgentTool.sleep`, a `beforeTool` gate's `sleep`): at `wakeAt` the task wakes with `time` and no key expires, so it can check on something and sleep on the same keys again, and a later delivery is still `delivered`. `until` keeps giving up on the keys, and wins when both are due. The host wakeup, `Harness.inspect` and the task graph show `wakeAt`. What a sleep waits for is one type, `Task.SleepFor`, which `Task.SleepOptions` and `AgentTool.ToolSleep` extend and `Hook.GateSleep` names.
