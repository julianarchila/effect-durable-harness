/**
 * A conversation's files in its sandbox, and a sandbox's files in the conversation. `extension` is the usual entry,
 * beside `SandboxTools.extension` and `Files.extension`:
 *
 * ```ts
 * Harness.layer({ extensions: [SandboxTools.extension(), Files.extension(), SandboxFiles.extension()] });
 * ```
 *
 * - **In.** A file of the store is at `/files/<id>/<name>` in the sandbox. It is put there when a `bash` command
 *   names that path, so a file no command uses costs nothing, and a sandbox that was replaced by an empty one gets
 *   it again.
 * - **Out.** `read_file` and `send_file` take the path of a file in the sandbox as well as an ID: the file is stored
 *   first, and the tool goes on with its reference. That is how a model sees the chart it drew, and gives it to the
 *   user.
 *
 * `place` and `capture` are the two moves, for a tool of your own. The bytes go through the Session's host, a piece
 * at a time.
 *
 * @since 0.5.0
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import { FileId, type FileRef, fileLineName } from "@effect-durable-harness/core/Message";
import * as Section from "@effect-durable-harness/core/Section";
import { FileStore, type FileStoreError } from "@effect-durable-harness/files/FileStore";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Sandbox from "./Sandbox.ts";

/** Where the store's files are in a sandbox. */
const ROOT = "/files";

/** The most bytes of a name: a file system takes 255, and a file is written under its name and a suffix first. */
const MAX_SEGMENT_BYTES = 248;

const encoder = new TextEncoder();

/**
 * A name as one segment of a path: no separators, no control characters, not a directory's own name, and no longer
 * than a file system takes.
 */
const segment = (name: string): string => {
  const safe = name.replaceAll(/[\p{Cc}/\\]+/gu, "_").trim();
  if (safe === "" || safe === "." || safe === "..") return "file";
  if (encoder.encode(safe).length <= MAX_SEGMENT_BYTES) return safe;
  const characters = Array.from(safe);
  while (encoder.encode(characters.join("")).length > MAX_SEGMENT_BYTES) characters.pop();
  return characters.join("");
};

/**
 * Where `place` puts a file: `/files/<id>/<name>`, with the name as the file's line in the transcript shows it
 * (`fileLineName`), so the path a model writes from that line is the file's.
 *
 * @category accessors
 * @since 0.5.0
 */
export const pathOf = (file: FileRef): string =>
  `${ROOT}/${segment(file.id)}/${segment(fileLineName(file))}`;

/** Those of `files` that are not in the sandbox whole, by their size there. */
const absent = (sandbox: Sandbox.Sandbox, files: ReadonlyArray<FileRef>) =>
  Effect.map(sandbox.sizes(files.map(pathOf)), (sizes) =>
    files.filter((file, index) => !Option.contains(sizes[index] ?? Option.none(), file.size)),
  );

const copy = (sandbox: Sandbox.Sandbox, file: FileRef) =>
  Effect.gen(function* () {
    const files = yield* FileStore;
    yield* sandbox.write(pathOf(file), files.read(file.id));
  });

/**
 * Copies a file of the store into the sandbox, at `pathOf(file)`, and answers that path. A file already there with
 * the same size is left alone: it is taken for the store's, which a command is told not to change.
 *
 * @category constructors
 * @since 0.5.0
 */
export const place: (
  sandbox: Sandbox.Sandbox,
  file: FileRef,
) => Effect.Effect<string, Sandbox.SandboxError | FileStoreError, FileStore> = Effect.fn(
  "SandboxFiles.place",
)(function* (sandbox, file) {
  const [missing] = yield* absent(sandbox, [file]);
  if (missing !== undefined) yield* copy(sandbox, missing);
  return pathOf(file);
});

/**
 * Options of `capture`.
 *
 * @category models
 * @since 0.5.0
 */
export interface CaptureOptions {
  /** The file's name. Default the path's last segment. */
  readonly name?: string | undefined;
  /**
   * The same key answers the first file captured under it, as `FileStore.put` does: in a tool, `call.key(...)`, so
   * a call that runs again stores nothing new.
   */
  readonly idempotencyKey?: string | undefined;
}

const noFileAt = (path: string) =>
  new Sandbox.SandboxError({ reason: new Sandbox.Refused({ message: `No file at ${path}` }) });

/** Stores the `size` bytes the sandbox has at `path`. */
const store = (
  sandbox: Sandbox.Sandbox,
  path: string,
  size: number,
  options: CaptureOptions | undefined,
) =>
  Effect.gen(function* () {
    const files = yield* FileStore;
    return yield* files.put({
      name: options?.name ?? path.slice(path.lastIndexOf("/") + 1),
      content: sandbox.read(path),
      size,
      idempotencyKey: options?.idempotencyKey,
    });
  });

/**
 * Stores a file of the sandbox as it is now, and answers its reference. Fails `Refused` when there is no file at
 * `path`, and with the store's `Rejected` for one it does not take, or one that changed while it was read.
 *
 * @category constructors
 * @since 0.5.0
 */
export const capture: (
  sandbox: Sandbox.Sandbox,
  path: string,
  options?: CaptureOptions,
) => Effect.Effect<FileRef, Sandbox.SandboxError | FileStoreError, FileStore> = Effect.fn(
  "SandboxFiles.capture",
)(function* (sandbox, path, options) {
  const [size = Option.none()] = yield* sandbox.sizes([path]);
  if (Option.isNone(size)) return yield* noFileAt(path);
  return yield* store(sandbox, path, size.value, options);
});

// -----------------------------------------------------------------------------
// extension
// -----------------------------------------------------------------------------

const ABOUT = `A file named as \`[file <ID>: <name> …]\` is in the sandbox at ${ROOT}/<ID>/<name>. It is put there when a command names ${ROOT}/<ID>, so listing ${ROOT} does not show every file. Treat it as read-only.
To look at a file you made in the sandbox, call read_file with its absolute path; to give it to the user, call send_file with its absolute path.`;

/** The most files one command places. */
const MAX_PLACED = 50;

/** `/files/<segment>` in a command: the segment ends at a separator, at a space or at what a shell reads as syntax. */
const PLACED = new RegExp(`${ROOT}/([^/\\s'"\`;|&()<>$\\\\*?]+)`, "gu");

const decodeFileId = Schema.decodeUnknownOption(FileId);

const textOf = (args: never, key: string): string | undefined =>
  Predicate.hasProperty(args, key) && Predicate.isString(args[key]) ? args[key] : undefined;

/** The files of the store that `text` names by their directory in the sandbox. */
const named = (text: string) =>
  Effect.gen(function* () {
    const files = yield* FileStore;
    const ids = [...new Set(Array.from(text.matchAll(PLACED), (match) => match[1]))]
      .slice(0, MAX_PLACED)
      .flatMap((id) => Option.toArray(decodeFileId(id)));
    const found = yield* Effect.forEach(ids, (id) => files.get(id), { concurrency: 8 });
    return found.flatMap((file) => Option.toArray(file));
  });

/**
 * Puts the files a command names where it names them. Nothing here fails the command: a file that is gone or a
 * sandbox that does not answer leaves the path empty, and the command says so itself. One file that cannot be
 * placed does not keep the others out.
 */
const placeNamed = (args: never, call: AgentTool.Call) =>
  Effect.gen(function* () {
    // A call that woke is the same command, already under way.
    if (call.wake !== undefined) return;
    const files = yield* named(`${textOf(args, "command") ?? ""}\n${textOf(args, "cwd") ?? ""}`);
    if (files.length === 0) return;
    const sandbox = yield* Sandbox.forCall(call);
    yield* Effect.forEach(
      yield* absent(sandbox, files),
      (file) => Effect.catchCause(copy(sandbox, file), (cause) => notPlaced(file.id, cause)),
      { discard: true },
    );
  }).pipe(
    Effect.catchCause((cause) => notPlaced("the command's files", cause)),
    Effect.withSpan("SandboxFiles.placeNamed"),
  );

const notPlaced = (what: string, cause: unknown) =>
  Effect.logWarning(`sandbox files: ${what} not placed`, cause);

/**
 * `inner` with `execute` in place of its own. `execute` runs `inner` with `AgentTool.run`, which finds a declared
 * tool's handler too.
 */
const executing = (
  inner: AgentTool.Any,
  execute: (
    args: never,
    call: AgentTool.Call,
  ) => Effect.Effect<AgentTool.ToolExecutionResult | AgentTool.ToolPark, unknown, unknown>,
  description = inner.definition.description,
): AgentTool.Any => {
  const definition = { ...inner.definition, description, execute };
  return { ...inner, definition };
};

/** `bash`, with the files its command names put in place first. */
const placing = (inner: AgentTool.Any): AgentTool.Any =>
  executing(inner, (args, call) =>
    Effect.andThen(placeNamed(args, call), AgentTool.run(inner, args)),
  );

const refused = (message: string): AgentTool.ToolExecutionResult => ({
  output: [{ type: "text", text: message }],
  isError: true,
});

/** The file of the store that `place` puts at `path`, if `path` is such a path. */
const placedAt = (path: string) =>
  Effect.gen(function* () {
    if (!path.startsWith(`${ROOT}/`)) return Option.none<FileRef>();
    const id = decodeFileId(path.slice(ROOT.length + 1).split("/")[0]);
    if (Option.isNone(id)) return Option.none<FileRef>();
    const files = yield* FileStore;
    return Option.filter(yield* files.get(id.value), (file) => pathOf(file) === path);
  });

/** The arguments of a call, with `file` the ID of the file its path named. */
const withFile = (args: never, file: FileId): never =>
  // SAFETY: `args` is what the tool's `parameters` decoded, an object whose `file` is a string; the tool reads
  // nothing else of the change.
  Object.assign({}, args as object, { file }) as never;

/** The file a path of the sandbox names, or why there is none: what the model reads as the call's error. */
type Found =
  | { readonly _tag: "File"; readonly id: FileId }
  | { readonly _tag: "NoFile"; readonly message: string };

const file = (id: FileId): Found => ({ _tag: "File", id });
const noFile = (message: string): Found => ({ _tag: "NoFile", message });

/**
 * The file at `path` in the sandbox: the store's own when it is one it placed, or a new one, stored as it is now.
 * A placed file is the store's while its size is: a command that changed it and kept its length changed nothing
 * the store knows of.
 */
const fileAt = (path: string, call: AgentTool.Call) =>
  Effect.gen(function* () {
    const placed = yield* placedAt(path);
    const sandbox = yield* Sandbox.existing(call);
    if (Option.isNone(sandbox)) {
      return Option.match(placed, {
        onSome: (stored) => file(stored.id),
        onNone: () => noFile(`No file at ${path}: there is no sandbox yet.`),
      });
    }
    const [size = Option.none()] = yield* sandbox.value.sizes([path]);
    // A file of the store that the sandbox has as it was placed, or does not have yet, is that file.
    if (
      Option.isSome(placed) &&
      Option.getOrElse(size, () => placed.value.size) === placed.value.size
    ) {
      return file(placed.value.id);
    }
    if (Option.isNone(size)) return noFile(`No file at ${path} in the sandbox.`);
    return yield* store(sandbox.value, path, size.value, {
      idempotencyKey: call.key(`capture:${path}`),
    }).pipe(
      Effect.map((stored) => file(stored.id)),
      // Too large for the store, or changed while it was read.
      Effect.catchReason("FileStoreError", "Rejected", (reason) =>
        Effect.succeed(noFile(`${path} was not taken: ${reason.message}`)),
      ),
    );
  });

/**
 * A tool that takes a file's ID as `file`, taking an absolute path of the sandbox too: the file there is stored,
 * and the tool goes on with its ID.
 */
const capturing = (inner: AgentTool.Any): AgentTool.Any =>
  executing(
    inner,
    (args, call) =>
      Effect.gen(function* () {
        const named = textOf(args, "file")?.trim();
        if (named === undefined || !named.includes("/")) return yield* AgentTool.run(inner, args);
        if (!named.startsWith("/")) {
          return refused(`${named} is not an absolute path: name a file of the sandbox from /.`);
        }
        const found = yield* fileAt(named, call);
        return found._tag === "File"
          ? yield* AgentTool.run(inner, withFile(args, found.id))
          : refused(found.message);
      }),
    `${inner.definition.description} \`file\` may also be the absolute path of a file in the sandbox.`,
  );

/**
 * Options of `extension`.
 *
 * @category models
 * @since 0.5.0
 */
export interface ExtensionOptions {
  /** Default `sandbox-files`. */
  readonly name?: string | undefined;
}

/**
 * Joins the sandbox and the files of an agent that has both `SandboxTools.extension` and `Files.extension`: `bash`
 * finds the files its command names under `/files`, `read_file` and `send_file` take a path of the sandbox, and a
 * section of the prompt tells the model so. A tool it wraps that the agent lacks is left out, with nothing else
 * changed.
 *
 * @category constructors
 * @since 0.5.0
 */
export const extension = (options: ExtensionOptions = {}) =>
  Extension.make(options.name ?? "sandbox-files", {
    sections: [Section.make("sandbox-files", () => Effect.succeed(ABOUT))],
    wraps: [
      { tool: "bash", wrap: placing },
      { tool: "read_file", wrap: capturing },
      { tool: "send_file", wrap: capturing },
    ],
  });
