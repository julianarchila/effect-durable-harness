---
"@effect-durable-harness/host": minor
---

A prompt sent over the session socket can name files: `submit` takes `files`, the IDs of files stored beforehand, and `Host.socket`'s new `files` option answers their references, which the prompt then holds after its text. A socket without the option refuses such a prompt. The option answers `None` for a file the Session lacks, which refuses the prompt (`invalid`); a failure or no answer in `Host.FILES_TIMEOUT` fails the command (`failed`), to be sent again, and a prompt sent again answers the submission it made. `SessionClient.submit` takes `files` as references and lists them in `sending`, and `ConversationState` gives each entry and queued input its `files`. A `submit` with files may have empty text.
