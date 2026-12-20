---
"@effect-durable-harness/core": patch
---

Two JSON values with equal arrays compare equal. A nested call or keyed task made again with the same key and arguments that contain an array is found again instead of failing with `InvalidNestedCall`, and a phase that returns the same checkpoint with an array in it faults for no durable progress.
