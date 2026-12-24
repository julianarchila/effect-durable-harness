---
"@effect-durable-harness/host": patch
"@effect-durable-harness/cloudflare": patch
---

A Session that only sleeps keeps the earlier alarm its last activity left, instead of moving it to its deadline. It may wake once before the deadline, and a commit that follows no longer waits for the alarm service (about 80 ms on Cloudflare).
