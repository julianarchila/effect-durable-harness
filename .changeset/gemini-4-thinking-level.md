---
"@effect-durable-harness/opencode": patch
---

Gemini 4 and any later Gemini get a `thinkingLevel` instead of a `thinkingBudget`, which Vertex refuses with a 400. Only Gemini 1.x and 2.x keep the budget, and ids under a `models/` or `publishers/google/models/` prefix are recognized. A model's `thinkingLevelMap` can now map to `xhigh`, which `gemini-4-hydrogen` accepts. With thinking off and no fallback level in the map, Gemini 4 sends `includeThoughts: false` with no budget.
