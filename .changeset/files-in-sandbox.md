---
"@effect-durable-harness/sandbox": minor
---

Add `SandboxFiles`, which joins the sandbox and `@effect-durable-harness/files`. With `SandboxFiles.extension()`, a `bash` command finds the files whose directory it names (`/files/<id>`) at `/files/<id>/<name>`, and `read_file` and `send_file` take the absolute path of a file in the sandbox, which is stored first. `place` and `capture` are the two moves on their own. `Sandbox` gains `read` and `write`, which move a file of any size as a stream, and `sizes`; `Posix.make` implements them over the one `exec`, so a platform's provider needs no change.
