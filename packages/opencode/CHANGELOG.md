# @effect-durable-harness/opencode

## 0.5.0

### Minor Changes

- 3b9ecb2: A transcript holds files by reference: user content and tool results take `{ type: "file", file: FileRef }`, which a model reads as one line of text naming the file's ID. A request's messages stay as the transcript's, and the bytes of the files a model is to read travel beside them, by ID (`GenerateRequest.files`). `beforeRequest` receives `{ messages, model, files }` and may answer `files` with the bytes it loaded; `ResolvedModel.input` gains `"pdf"`. `OpencodeModels` sends an image or a PDF whose bytes are there to a model that reads its type, after its line, and the line alone otherwise. A compaction's summary keeps the lines of the files it covers.

### Patch Changes

- Updated dependencies [3b9ecb2]
  - @effect-durable-harness/core@0.5.0

## 0.4.0

### Patch Changes

- Updated dependencies [c6a9c1b]
- Updated dependencies [24beb59]
- Updated dependencies [ecd5f47]
  - @effect-durable-harness/core@0.4.0

## 0.3.0

### Patch Changes

- Updated dependencies [d3cf9df]
  - @effect-durable-harness/core@0.3.0

## 0.2.1

### Patch Changes

- 90bcfae: Gemini 4 and any later Gemini get a `thinkingLevel` instead of a `thinkingBudget`, which Vertex refuses with a 400. Only Gemini 1.x and 2.x keep the budget, and ids under a `models/` or `publishers/google/models/` prefix are recognized. A model's `thinkingLevelMap` can now map to `xhigh`, which `gemini-4-hydrogen` accepts. With thinking off and no fallback level in the map, Gemini 4 sends `includeThoughts: false` with no budget.
- @effect-durable-harness/core@0.2.1

## 0.2.0

### Minor Changes

- 18c0512: Move to `@opencode/ai` 2.4.6. Its models come from the lowercase provider functions, such as `anthropic({ apiKey }).model(id)` and `google({ apiKey }).model(id)`, instead of `Anthropic.configure(...)` and `Google.configure(...)`. `layerFromClient` now requires opencode's `AIService` instead of `LLMClientService`; `TestLLM.testLayer()` still provides it. A refusal's error message is now opencode's `detail`, which adds the category to the explanation, such as `Declined: cyber (cyber)`.

### Patch Changes

- @effect-durable-harness/core@0.2.0

## 0.1.1

### Patch Changes

- Add a README to each package.
- Updated dependencies
  - @effect-durable-harness/core@0.1.1
