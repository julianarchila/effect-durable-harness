---
"@effect-durable-harness/host": minor
"@effect-durable-harness/cloudflare": minor
---

`host.destroy(release?)` deletes a Session: it aborts its work, runs `release` for what the Session holds outside its storage, closes it, erases the object's storage and resets the instance. An `Engine` of your own needs the new `erase`, which deletes the object's storage.
