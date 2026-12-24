# @effect-durable-harness/sandbox

## 0.5.0

### Minor Changes

- 724d0d2: Add `SandboxFiles`, which joins the sandbox and `@effect-durable-harness/files`. With `SandboxFiles.extension()`, a `bash` command finds the files whose directory it names (`/files/<id>`) at `/files/<id>/<name>`, and `read_file` and `send_file` take the absolute path of a file in the sandbox, which is stored first. `place` and `capture` are the two moves on their own. `Sandbox` gains `read` and `write`, which move a file of any size as a stream, and `sizes`; `Posix.make` implements them over the one `exec`, so a platform's provider needs no change.

### Patch Changes

- Updated dependencies [3b9ecb2]
- Updated dependencies [2ace2f9]
  - @effect-durable-harness/core@0.5.0
  - @effect-durable-harness/files@0.5.0

## 0.4.0

### Minor Changes

- 858afb0: A sandbox for a Session's tools. `@effect-durable-harness/sandbox` has a `bash` tool whose commands outlive restarts, Python programs that call your tools, and an in-memory sandbox for tests. `@effect-durable-harness/cloudflare/CloudflareSandbox` runs it on Cloudflare Containers.

### Patch Changes

- Updated dependencies [c6a9c1b]
- Updated dependencies [24beb59]
- Updated dependencies [ecd5f47]
  - @effect-durable-harness/core@0.4.0
