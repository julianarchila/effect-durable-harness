/**
 * Files for an agent. `extension` is the usual entry: it loads the files a model can read into each request, and
 * gives the model `read_file` and `send_file`. `loader`, `readFile` and `sendFile` are its parts, for an agent that
 * composes its own. All of them read the Session's `FileStore`.
 *
 * A transcript holds a file by reference (`FileContent`): a user's input or a tool's result names it, and its bytes
 * stay in the store. Before each request the loader decides, file by file, what the model gets: the bytes of an
 * image or a PDF it can read, the text of a small text file, or one line that names the file and says how to open
 * it. Old files give way to new ones, so a long conversation does not send every image again forever.
 *
 * @since 0.5.0
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import * as Hook from "@effect-durable-harness/core/Hook";
import {
  type FileContent,
  FileId,
  FileRef,
  type Message,
  type TextContent,
  fileLine,
} from "@effect-durable-harness/core/Message";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { FileStore, type FileStoreError } from "./FileStore.ts";
import * as Lines from "./internal/lines.ts";
import { type Budget, DEFAULT_BUDGETS, type Kind, kindOf, Note, plan } from "./internal/plan.ts";
import { imageSize } from "./internal/sniff.ts";

export type { Budget, Kind } from "./internal/plan.ts";

// -----------------------------------------------------------------------------
// loader
// -----------------------------------------------------------------------------

/**
 * Options of `loader`.
 *
 * @category models
 * @since 0.5.0
 */
export interface LoaderOptions {
  /**
   * The limits of each kind of file a request carries; absent fields keep their defaults. Past `maxFiles` or
   * `maxBytes`, the oldest loaded files give way until half are left, and stay out: a provider's prompt cache holds
   * from one crossing to the next.
   */
  readonly budget?: Readonly<Partial<Record<Kind, Partial<Budget>>>> | undefined;
}

/** A provider refuses an image with a longer side. */
const MAX_IMAGE_SIDE = 8000;

/** How long one file may take to load before the request goes on without it. */
const LOAD_TIMEOUT = "30 seconds";

const text = (value: string): TextContent => ({ type: "text", text: value });

const decoder = new TextDecoder();

/** The bytes of a file as a request carries them, or why it carries none. */
type Loaded =
  | { readonly _tag: "Bytes"; readonly bytes: Uint8Array }
  | { readonly _tag: "Missing"; readonly note: string };

const missing = (note: string): Loaded => ({ _tag: "Missing", note });

/** Why an image is not sent, if it is not: a provider would refuse the whole request for it. */
const imageNote = (bytes: Uint8Array): string | undefined => {
  const size = imageSize(bytes);
  if (size === undefined) return Note.unreadable;
  return Math.max(size.width, size.height) > MAX_IMAGE_SIDE ? Note.tooLarge : undefined;
};

/**
 * Loads a file the plan chose. It never fails: a file that cannot be loaded is no reason to fail the request, so
 * the model is told why it sees only the line, and goes on.
 */
const load = (store: FileStore["Service"], file: FileRef, kind: Kind, maxBytes: number) =>
  // One byte past the limit shows a file longer than its reference says, without reading all of it.
  Stream.mkUint8Array(store.read(file.id, { offset: 0, length: maxBytes + 1 })).pipe(
    Effect.map((bytes): Loaded => {
      if (bytes.length > maxBytes) return missing(Note.tooLarge);
      const note = kind === "image" ? imageNote(bytes) : undefined;
      return note === undefined ? { _tag: "Bytes", bytes } : missing(note);
    }),
    Effect.timeout(LOAD_TIMEOUT),
    Effect.catchReason("FileStoreError", "NotFound", () => Effect.succeed(missing(Note.gone))),
    Effect.catch(() => Effect.succeed(missing(Note.failed))),
  );

/** `messages` with `stand(block)` in the place of each file of a user's message or a tool's result, in transcript order. */
const mapFiles = (
  messages: ReadonlyArray<Message>,
  stand: (block: FileContent) => TextContent | FileContent,
): ReadonlyArray<Message> =>
  messages.map(
    (message): Message =>
      (message.role === "user" || message.role === "toolResult") &&
      !Predicate.isString(message.content)
        ? {
            ...message,
            content: message.content.map((block) => (block.type === "file" ? stand(block) : block)),
          }
        : message,
  );

/** The files of a request's messages, in transcript order. */
const fileBlocks = (messages: ReadonlyArray<Message>): ReadonlyArray<FileContent> => {
  const blocks: Array<FileContent> = [];
  mapFiles(messages, (block) => {
    blocks.push(block);
    return block;
  });
  return blocks;
};

/**
 * The hook that loads a request's files: `Hook.generation({ beforeRequest })` over the Session's `FileStore`.
 *
 * Each place a file stands in the request is decided on its own. Where the model is to read an image or a PDF, the
 * file stays and its bytes join the request's `files`; where it is to read a text file, the file becomes its line
 * and its text; anywhere else it becomes its line, with what to do about it.
 *
 * @category constructors
 * @since 0.5.0
 */
export const loader = (options: LoaderOptions = {}): Hook.Hook<FileStore> => {
  const budgets: Record<Kind, Budget> = {
    image: { ...DEFAULT_BUDGETS.image, ...options.budget?.image },
    pdf: { ...DEFAULT_BUDGETS.pdf, ...options.budget?.pdf },
    text: { ...DEFAULT_BUDGETS.text, ...options.budget?.text },
  };
  return Hook.generation({
    beforeRequest: Effect.fn("Files.loader")(function* ({ messages, model, files }) {
      const blocks = fileBlocks(messages);
      if (blocks.length === 0) return undefined;
      const store = yield* FileStore;
      const decisions = plan(
        blocks.map((block) => block.file),
        model.input,
        budgets,
      );
      // A file that stands in several places is read once.
      const wanted = new Map<FileId, { readonly file: FileRef; readonly kind: Kind }>();
      decisions.forEach((decision, index) => {
        // SAFETY: `plan` answers one decision per file.
        const file = blocks[index]!.file;
        if (decision._tag === "Load") wanted.set(file.id, { file, kind: decision.kind });
      });
      const loaded = new Map(
        yield* Effect.forEach(
          wanted.values(),
          ({ file, kind }) =>
            Effect.map(
              load(store, file, kind, budgets[kind].maxFileBytes),
              (result) => [file.id, result] as const,
            ),
          { concurrency: 4 },
        ),
      );
      // What stands in each file's place, in the files' order, and the bytes of the files that stay.
      const sent = new Map(files);
      const stands = blocks.map((block, index): TextContent | FileContent => {
        // SAFETY: `plan` answers one decision per file.
        const decision = decisions[index]!;
        const file = block.file;
        if (decision._tag === "Line") return text(fileLine(file, decision.note));
        // SAFETY: every file with a `Load` decision was loaded above.
        const result = loaded.get(file.id)!;
        if (result._tag === "Missing") return text(fileLine(file, result.note));
        if (decision.kind === "text") {
          return text(
            `${fileLine(file)}\n${decoder.decode(result.bytes)}\n[end of file ${file.id}]`,
          );
        }
        sent.set(file.id, result.bytes);
        return block;
      });
      let place = 0;
      // SAFETY: `mapFiles` visits the files in the order `fileBlocks` listed them.
      return { messages: mapFiles(messages, () => stands[place++]!), files: sent };
    }),
  });
};

// -----------------------------------------------------------------------------
// tools
// -----------------------------------------------------------------------------

const FileArgument = Schema.String.annotate({
  description: "The ID of a file, as in `[file <ID>: <name> …]`.",
});

const DEFAULT_LINES = 2000;
const MAX_READ_CHARS = 50 * 1024;

const decodeFileId = Schema.decodeUnknownOption(FileId);

/** The file a model named, if the store has it. */
const find = (store: FileStore["Service"], id: string) =>
  Option.match(decodeFileId(id.trim()), {
    onNone: () => Effect.succeed(Option.none<FileRef>()),
    onSome: store.get,
  });

const failed = (message: string) => ({ output: [text(message)], isError: true as const });

const noFile = (id: string) => failed(`No file ${id.trim()}.`);

/**
 * The `read_file` tool.
 *
 * @category models
 * @since 0.5.0
 */
export type ReadFile = AgentTool.AgentTool<
  {
    readonly file: string;
    readonly offset?: number | undefined;
    readonly limit?: number | undefined;
  },
  Schema.Json,
  FileStoreError,
  FileStore
>;

/**
 * `read_file`: a window of a text file's lines, or an image or a PDF as a file of the result, which the loader then
 * loads for a model that reads it. It is how a model sees a file again once it gave way to newer ones.
 *
 * @category constructors
 * @since 0.5.0
 */
export const readFile: ReadFile = AgentTool.make("read_file", {
  description:
    "Read a file by its ID. A text file is returned as lines: `offset` is the first line (from 1) and `limit` how " +
    `many, for a file too long for one call. A line longer than ${Lines.MAX_LINE_CHARS} characters counts as ` +
    "several. An image or a PDF is shown to you.",
  parameters: Schema.Struct({
    file: FileArgument,
    offset: Schema.optional(
      Schema.Number.annotate({ description: "The first line to read, from 1. Default 1." }),
    ),
    limit: Schema.optional(
      Schema.Number.annotate({
        description: `How many lines to read. Default ${DEFAULT_LINES}.`,
      }),
    ),
  }),
  replay: "safe",
  execute: Effect.fn("Files.readFile")(function* ({ file: id, offset, limit }) {
    const store = yield* FileStore;
    const found = yield* find(store, id);
    if (Option.isNone(found)) return noFile(id);
    const file = found.value;
    const kind = kindOf(file.mediaType);
    if (kind === undefined) {
      return failed(
        `${fileLine(file)} cannot be read here: it is neither text, an image nor a PDF.`,
      );
    }
    if (kind !== "text") return { output: [{ type: "file", file }] };
    const from = Math.max(1, Math.floor(offset ?? 1));
    const lines = Lines.window(
      from,
      Math.max(1, Math.floor(limit ?? DEFAULT_LINES)),
      MAX_READ_CHARS,
    );
    yield* store.read(file.id).pipe(
      Stream.decodeText(),
      Stream.map((chunk) => {
        Lines.scan(lines, chunk);
        return lines.more;
      }),
      // The window is full: the rest of the file is not read.
      Stream.takeUntil((more) => more),
      Stream.runDrain,
    );
    Lines.finish(lines);
    if (lines.lines.length === 0) {
      return AgentTool.text(`${file.name} has ${lines.line - 1} lines: none from ${from}.`);
    }
    const last = from + lines.lines.length - 1;
    const range = `[lines ${from}–${last} of ${file.name}`;
    return AgentTool.text(
      `${lines.lines.join("\n")}\n${range}${
        lines.more ? `; more follow: call read_file with offset ${last + 1}]` : "; the end]"
      }`,
    );
  }),
});

/**
 * What a `send_file` call reports: the files it delivered, and the text to go with them. A UI shows them from the
 * call's result entry, and a channel sends them from an `afterTool` hook, with the call's ID as its idempotency key.
 *
 * @category models
 * @since 0.5.0
 */
export const SendFileDetails = Schema.Struct({
  files: Schema.Array(FileRef),
  caption: Schema.optionalKey(Schema.String),
});
export type SendFileDetails = typeof SendFileDetails.Type;

/**
 * The `send_file` tool.
 *
 * @category models
 * @since 0.5.0
 */
export type SendFile = AgentTool.AgentTool<
  { readonly file: string; readonly caption?: string | undefined },
  SendFileDetails,
  FileStoreError,
  FileStore
>;

/**
 * `send_file`: delivers a file to the user. The call's result is the record of the delivery (`SendFileDetails`):
 * the tool sends nothing itself, since where a file goes is the application's (a chat's UI, a messaging channel).
 *
 * @category constructors
 * @since 0.5.0
 */
export const sendFile: SendFile = AgentTool.make("send_file", {
  description:
    "Give the user a file, by its ID: a result you made or a file they asked for. Use `caption` for a line of " +
    "text to go with it.",
  parameters: Schema.Struct({
    file: FileArgument,
    caption: Schema.optional(
      Schema.String.annotate({ description: "A short text shown with the file." }),
    ),
  }),
  details: SendFileDetails,
  replay: "safe",
  execute: Effect.fn("Files.sendFile")(function* ({ file: id, caption }) {
    const found = yield* find(yield* FileStore, id);
    if (Option.isNone(found)) return noFile(id);
    const file = found.value;
    return AgentTool.text(`Sent ${fileLine(file)} to the user.`, {
      details: caption === undefined ? { files: [file] } : { files: [file], caption },
    });
  }),
});

// -----------------------------------------------------------------------------
// extension
// -----------------------------------------------------------------------------

/**
 * Options of `extension`.
 *
 * @category models
 * @since 0.5.0
 */
export interface ExtensionOptions extends LoaderOptions {
  /** Default `files`. */
  readonly name?: string | undefined;
}

/**
 * The loader, `read_file` and `send_file`. The agent's layer must provide `FileStore`.
 *
 * @category constructors
 * @since 0.5.0
 */
export const extension = (
  options: ExtensionOptions = {},
): Extension.Extension<
  readonly [],
  readonly [ReadFile, SendFile],
  readonly [],
  readonly [Hook.Hook<FileStore>]
> =>
  Extension.make(options.name ?? "files", {
    tools: [readFile, sendFile],
    hooks: [loader(options)],
  });
