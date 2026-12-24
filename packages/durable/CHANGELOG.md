# @effect-durable-harness/core

## 0.5.0

### Minor Changes

- 3b9ecb2: A transcript holds files by reference: user content and tool results take `{ type: "file", file: FileRef }`, which a model reads as one line of text naming the file's ID. A request's messages stay as the transcript's, and the bytes of the files a model is to read travel beside them, by ID (`GenerateRequest.files`). `beforeRequest` receives `{ messages, model, files }` and may answer `files` with the bytes it loaded; `ResolvedModel.input` gains `"pdf"`. `OpencodeModels` sends an image or a PDF whose bytes are there to a model that reads its type, after its line, and the line alone otherwise. A compaction's summary keeps the lines of the files it covers.

### Patch Changes

- @effect-durable-harness/delta@0.5.0

## 0.4.0

### Minor Changes

- c6a9c1b: A tool call can admit nested calls from outside: it declares which tools outside callers may run under it with `ToolContext.admit`, and the host runs one with `Harness.executeTool(parent, name, args, { key })`, which returns the nested call's handle while the parent is live and not settling, parked or running.
- ecd5f47: A sleep takes `wakeAt` beside `until` (`Task.sleep`, `AgentTool.sleep`, a `beforeTool` gate's `sleep`): at `wakeAt` the task wakes with `time` and no key expires, so it can check on something and sleep on the same keys again, and a later delivery is still `delivered`. `until` keeps giving up on the keys, and wins when both are due. The host wakeup, `Harness.inspect` and the task graph show `wakeAt`. What a sleep waits for is one type, `Task.SleepFor`, which `Task.SleepOptions` and `AgentTool.ToolSleep` extend and `Hook.GateSleep` names.

### Patch Changes

- 24beb59: Two JSON values with equal arrays compare equal. A nested call or keyed task made again with the same key and arguments that contain an array is found again instead of failing with `InvalidNestedCall`, and a phase that returns the same checkpoint with an array in it faults for no durable progress.
- @effect-durable-harness/delta@0.4.0

## 0.3.0

### Minor Changes

- d3cf9df: Telemetry follows the OpenTelemetry GenAI semantic conventions (v1.37–v1.41), so a GenAI backend (Cloudflare's Agents dashboard, Axiom, Datadog, Langfuse, PostHog) reads the agent with no translation:
  - An agent run is an `invoke_agent {agent}` span, the parent of its phases.
  - A model request is `chat {model}` (kind client), formerly `durable.generation.request`, with every token count (`gen_ai.usage.input_tokens` now includes cached tokens, plus `cache_read`, `cache_creation` and `reasoning`) and `durable.usage.cost`. Compaction requests are `chat` spans too, formerly `durable.compaction.request`.
  - A tool call is `execute_tool {tool}`, formerly `durable.tool.call`, with `gen_ai.tool.name`, `gen_ai.tool.call.id` and `gen_ai.tool.type`.
  - `gen_ai.conversation.id` is the conversation's provider session, and `gen_ai.response.finish_reasons` uses the conventions' values (`tool_call` for `toolUse`).
  - `Telemetry.GenAI` (`Telemetry.layerGenAI`) sets `gen_ai.agent.name` and opts into content: messages, system instructions, tool definitions, tool arguments and results, as JSON strings. Content is off by default.

  Migration: a query on `durable.generation.request`, `durable.compaction.request` or `durable.tool.call` by name now matches `gen_ai.operation.name` (`chat`, `execute_tool`); the `durable.*` attributes are unchanged. A run's links to other queued inputs are on its `invoke_agent` span, not on each phase.

  `@effect-durable-harness/host`: `AgentOptions.telemetry` gives an object its own telemetry, a layer built once per instance (`OtlpTracer.layer`, `Otlp.layer`, any `Tracer`). Every span the object starts goes to its `Tracer`, whichever event it ends in, so a run arrives as one tree; the host flushes its `OtlpExporter.Flusher` after each event with the engine's `waitUntil`, for up to 10 s. A layer that fails to build is logged, and the object falls back to each event's telemetry. Without it the object uses each event's telemetry, as before.

  `@effect-durable-harness/cloudflare` adds `AgentTraces`, an object telemetry for Cloudflare's Agents dashboard: `telemetry: yield* AgentTraces.telemetry()` binds the Worker's `otlp` binding and sends it the GenAI spans only, each under its nearest GenAI ancestor, as the binding requires. Where the binding is absent (`alchemy dev`, tests) it answers none, and the object keeps each event's telemetry.

### Patch Changes

- @effect-durable-harness/delta@0.3.0

## 0.2.1

### Patch Changes

- @effect-durable-harness/delta@0.2.1

## 0.2.0

### Patch Changes

- @effect-durable-harness/delta@0.2.0

## 0.1.1

### Patch Changes

- Add a README to each package.
- Updated dependencies
  - @effect-durable-harness/delta@0.1.1
