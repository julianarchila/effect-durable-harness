---
"@effect-durable-harness/core": minor
"@effect-durable-harness/opencode": minor
---

A transcript holds files by reference: user content and tool results take `{ type: "file", file: FileRef }`, which a model reads as one line of text naming the file's ID. A request's messages stay as the transcript's, and the bytes of the files a model is to read travel beside them, by ID (`GenerateRequest.files`). `beforeRequest` receives `{ messages, model, files }` and may answer `files` with the bytes it loaded; `ResolvedModel.input` gains `"pdf"`. `OpencodeModels` sends an image or a PDF whose bytes are there to a model that reads its type, after its line, and the line alone otherwise. A compaction's summary keeps the lines of the files it covers.
