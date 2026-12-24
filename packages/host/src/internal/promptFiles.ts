/** The files of a prompt sent over the session socket: the references the application answers for the IDs it names. */
import type { FileId, FileRef, UserContent } from "@effect-durable-harness/core/Message";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

/**
 * Answers the references of the files a prompt names, in their order; `None` refuses the prompt. It is the
 * application's (`Host.socket`'s `files`).
 */
export type Resolve<C, RF = never> = (
  connection: C,
  ids: ReadonlyArray<FileId>,
) => Effect.Effect<Option.Option<ReadonlyArray<FileRef>>, FilesUnavailable, RF>;

/** A prompt named files it may not hold. */
export class FilesRefused extends Schema.TaggedError<FilesRefused>()("FilesRefused", {
  message: Schema.String,
}) {}

/** The application could not say what a prompt's files are: the prompt may be sent again. */
export class FilesUnavailable extends Schema.TaggedError<FilesUnavailable>()(
  "FilesUnavailable",
  {},
) {
  override get message(): string {
    return "The prompt's files could not be read";
  }
}

/**
 * The content of a prompt that names files: its text, then each file as a block that holds the reference the
 * application answered. A client's word for a file's name, type or size is not taken, and neither is its claim that
 * a file is this Session's.
 */
export const content = <C, RF>(
  resolve: Resolve<C, RF> | undefined,
  connection: Option.Option<C>,
  text: string,
  ids: ReadonlyArray<FileId>,
): Effect.Effect<UserContent, FilesRefused | FilesUnavailable, RF> =>
  Effect.gen(function* () {
    if (resolve === undefined) {
      return yield* new FilesRefused({ message: "This socket takes no files" });
    }
    if (Option.isNone(connection)) {
      return yield* new FilesRefused({ message: "The connection's state cannot be read" });
    }
    const files = yield* resolve(connection.value, ids);
    // The file of each ID, in the IDs' order, or the blocks would not be the files the client named.
    if (
      Option.isNone(files) ||
      files.value.length !== ids.length ||
      files.value.some((file, index) => file.id !== ids[index])
    ) {
      return yield* new FilesRefused({ message: "The prompt's files were refused" });
    }
    return [
      ...(text.length === 0 ? [] : [{ type: "text" as const, text }]),
      ...files.value.map((file) => ({ type: "file" as const, file })),
    ];
  });
