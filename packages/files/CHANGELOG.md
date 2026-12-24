# @effect-durable-harness/files

## 0.5.0

### Minor Changes

- 2ace2f9: Add `@effect-durable-harness/files`. `FileStore` holds a Session's files (`put` is idempotent with a key, stores nothing when it fails or is interrupted midway, reads a file's type from its bytes and cleans its name; a file is one object, with its name and type as the object's metadata); `Files.extension()` loads into each request what its model reads of the conversation's files, within a budget per kind, and adds the `read_file` and `send_file` tools; `FileHttp` has the upload and download handlers, and `FileClient` the browser's upload. `R2FileStore` in `@effect-durable-harness/cloudflare` is the store on R2.

### Patch Changes

- Updated dependencies [3b9ecb2]
  - @effect-durable-harness/core@0.5.0
