# @effect-durable-harness/host

## 0.5.0

### Minor Changes

- cdac30c: A prompt sent over the session socket can name files: `submit` takes `files`, the IDs of files stored beforehand, and `Host.socket`'s new `files` option answers their references, which the prompt then holds after its text. A socket without the option refuses such a prompt. The option answers `None` for a file the Session lacks, which refuses the prompt (`invalid`); a failure or no answer in `Host.FILES_TIMEOUT` fails the command (`failed`), to be sent again, and a prompt sent again answers the submission it made. `SessionClient.submit` takes `files` as references and lists them in `sending`, and `ConversationState` gives each entry and queued input its `files`. A `submit` with files may have empty text.

### Patch Changes

- Updated dependencies [3b9ecb2]
  - @effect-durable-harness/core@0.5.0
  - @effect-durable-harness/delta@0.5.0

## 0.4.0

### Minor Changes

- 858afb0: `host.destroy(release?)` deletes a Session: it aborts its work, runs `release` for what the Session holds outside its storage, closes it, erases the object's storage and resets the instance. An `Engine` of your own needs the new `erase`, which deletes the object's storage.

### Patch Changes

- 858afb0: A Session that only sleeps keeps the earlier alarm its last activity left, instead of moving it to its deadline. It may wake once before the deadline, and a commit that follows no longer waits for the alarm service (about 80 ms on Cloudflare).
- Updated dependencies [c6a9c1b]
- Updated dependencies [24beb59]
- Updated dependencies [ecd5f47]
  - @effect-durable-harness/core@0.4.0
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

- Updated dependencies [d3cf9df]
  - @effect-durable-harness/core@0.3.0
  - @effect-durable-harness/delta@0.3.0

## 0.2.1

### Patch Changes

- @effect-durable-harness/delta@0.2.1
  - @effect-durable-harness/core@0.2.1

## 0.2.0

### Patch Changes

- @effect-durable-harness/delta@0.2.0
  - @effect-durable-harness/core@0.2.0

## 0.1.1

### Patch Changes

- Add a README to each package.
- Updated dependencies
  - @effect-durable-harness/core@0.1.1
  - @effect-durable-harness/delta@0.1.1
