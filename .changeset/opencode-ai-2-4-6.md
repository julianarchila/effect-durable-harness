---
"@effect-durable-harness/opencode": minor
---

Move to `@opencode/ai` 2.4.6. Its models come from the lowercase provider functions, such as `anthropic({ apiKey }).model(id)` and `google({ apiKey }).model(id)`, instead of `Anthropic.configure(...)` and `Google.configure(...)`. `layerFromClient` now requires opencode's `AIService` instead of `LLMClientService`; `TestLLM.testLayer()` still provides it. A refusal's error message is now opencode's `detail`, which adds the category to the explanation, such as `Declined: cyber (cyber)`.
