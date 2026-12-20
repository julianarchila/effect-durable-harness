# Design decisions

Decisions about the kernel's semantics that a user of the library would notice, each with its reason.

## Kernel

- **Static registry.** Extensions are fixed when `Harness.layer` is built, so their requirements are part of the layer's type. A deploy replaces the code: there is no hot reload and no task handover.
- **Schemas type everything stored.** A document value, a task migration's input or checkpoint, and an entry's `model` (which must be model messages) are checked against their schemas; a value they reject fails the read or the commit, or blocks the task `migration_failed`. The reason: handlers receive decoded values, so a value with no decoded form has nothing to run with.
- **A safe replay decodes its stored arguments again.** Recovery after a tool call's intent, and its run after a park, decode the stored arguments with the current `parameters`. A deploy that narrows the schema ends the call `invalid_arguments`, and a `cancel` whose arguments no longer decode does not run.
- **A sleep has two deadlines.** `until` gives up on the sleep's signal keys: when it comes first, every listed key that holds nothing expires, so a sender that arrives late gets a definite `closed` and the task cannot wait on that key again. `wakeAt` only wakes the task, with `time`, and expires nothing, for a check that keeps listening (a webhook with a polling fallback, a process whose exit notice may be lost); the task sleeps on the same keys again. A ready key wakes first, then `until`, then `wakeAt`; when both times are due, `until` wins. The reason: one deadline cannot say both "stop waiting" and "look again", and a late sender must not be told `closed` by a sleep that is still listening.
- **Closing cannot fail.** Closing a Session is the end of its layer's scope, whose finalizers cannot fail. When the final store of held deferred commits fails, close succeeds and the failure is in `closed` (`failed`).
- **Interruption is the abort.** An abort reaches a running tool as its interruption, so a tool cannot ignore it and park anyway. Close interrupts invocations in the step that seals the Session; no handler code starts after it.
- **The Session doesn't own its storage.** The layer that provides `AgentStorage` closes it. A storage failure reaches the caller as `SessionFailed`, with the backend's error as cause.

- **Telemetry follows the OpenTelemetry GenAI conventions.** An agent run is `invoke_agent`, a model request `chat {model}`, a tool call `execute_tool {tool}`, with the attribute names of v1.37–v1.41, pinned until a change is decided here. The `durable.*` spans (submission, phase) and attributes stay beside them for what the conventions have no name for. The reason: in Effect the `Tracer` is the exporter, and the consumer provides it as a layer (`OtlpTracer`, Alchemy's); there is no adapter between the kernel and the exporter where pi translates its own names, so the kernel emits the standard itself and switching backends is switching that layer. This departs from pi-durable, which keeps `pi.*` names and leaves the translation to an adapter.
- **A run is a conversation's, not a task's.** One user turn runs several `core.generation` tasks (a follow-up after tool calls), so `invoke_agent` is opened at the conversation's first generation phase in a process and ended when no generation task of that conversation is live, when a task in another trace (the next queued input) starts a new run, or when the Harness closes. A span cannot outlive its process: a run resumed after a restart opens a new `invoke_agent` in the same trace, and the old one, never ended, is lost. On a host that evicts an idle instance this includes a run parked on a tool (`AgentTool.wait`, an approval): its exported children keep a parent that never arrives. Ending the run when it parks would avoid that, at the cost of a new `invoke_agent` after every park and retry sleep; not decided.
- **Content is the consumer's choice.** Prompts, system instructions, tool definitions, model output, tool arguments and results are recorded on the GenAI spans only when the consumer provides `Telemetry.GenAI` with `captureContent`, as JSON strings in the GenAI message format; off by default, as the conventions require. `gen_ai.conversation.id` is the provider session (`ProviderSession`), a real, stable id that a fork renews.

## Outside the kernel

The execution environment, code mode and sandboxes are packages built on the kernel's guarantees: the environment resolved per call, replay policy, a stable `callId` and keyed nested calls.

## Host

The host runs a Session in a Durable Object instead of a long-lived process.

- Wakeups use the object's alarm, armed before the commit that leaves a live task. While there is active work, a 30 s keep-alive alarm runs and the instance is held in memory (`Engine.keepAwake`), and it is billed for that time. Long waits belong in parked tools (`AgentTool.wait`, `AgentTool.sleep`) or `sleepUntil`, which hold no invocation.
- A fallback alarm is armed before the Harness opens, so an instance whose start fails starts again. The object aborts itself when the Harness closes with a storage failure.
- Create and fork commands keep a receipt per request ID, in the same commit.
- An object's telemetry is the consumer's layer (`AgentOptions.telemetry`), built once per instance and flushed after each event with `waitUntil`; its `Tracer` traces every span the object starts, in whichever event it ends. The reason: a run's spans outlive the event that started them (a phase runs in the next alarm, `invoke_agent` across the whole turn), and Alchemy builds a Worker's telemetry per event, so a per-event exporter drops what ends after its event. Without the option the object uses each event's telemetry, with the event-tracer bridge. Where the spans go (OTLP, the Agents dashboard, several backends through a collector) and with which limits is the consumer's choice; the host owns only that every span reaches the one tracer and is flushed.

## Open questions

- **Document visibility across extensions.** Today a document token is the capability. Reopen when an app needs one extension's documents kept from another.
- **Mandatory extensions.** `configure` can remove any extension, policies included. Reopen when an app needs a policy that neither its code nor a subagent can remove.
