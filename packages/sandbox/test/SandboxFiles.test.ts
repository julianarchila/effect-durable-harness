// A conversation's files in its sandbox and a sandbox's files in the conversation, over the memory sandbox and an
// in-memory store.
import { assert, describe, it } from "@effect/vitest";
import type * as Schema from "effect/Schema";
import { type FileRef, fileLine } from "@effect-durable-harness/core/Message";
import * as Files from "@effect-durable-harness/files/Files";
import * as FileStore from "@effect-durable-harness/files/FileStore";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as SandboxFiles from "../src/SandboxFiles.ts";
import { SandboxProvider } from "../src/SandboxProvider.ts";
import * as SandboxTools from "../src/SandboxTools.ts";
import * as MemorySandbox from "../src/testing/MemorySandbox.ts";
import { open, scriptedModel, storage, textOf, toolResults } from "./support.ts";

const PNG = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 13]);

/** `cat <path>` prints a file; `draw <path>` makes an image there. */
const interpreter: MemorySandbox.Interpreter = (process) => {
  const [program, path = ""] = process.command.split(" ");
  if (program === "cat") {
    return Option.match(process.readFile(path), {
      onNone: () => Effect.as(process.print(`cat: ${path}: No such file\n`), 1),
      onSome: (text) => Effect.as(process.print(text), 0),
    });
  }
  if (program === "draw") {
    return Effect.as(Effect.andThen(process.writeFile(path, PNG), process.print("drawn\n")), 0);
  }
  return Effect.as(process.print(`no program ${program}\n`), 127);
};

/**
 * A harness with `bash`, the files tools and `SandboxFiles`. `calls` answers the tool call of each user text, given
 * the files stored before it opened.
 */
const fixture = (
  stored: ReadonlyArray<{ readonly name: string; readonly content: string }>,
  calls: (
    files: ReadonlyArray<FileRef>,
  ) => Record<string, { tool: string; args: Schema.JsonObject }>,
) =>
  Effect.gen(function* () {
    const sandboxes = yield* MemorySandbox.make(interpreter);
    const store = FileStore.make(FileStore.makeMemoryBackend());
    const files = yield* Effect.forEach(stored, (file) =>
      store.put({ name: file.name, content: new TextEncoder().encode(file.content) }),
    );
    const opened = yield* open(
      yield* storage,
      scriptedModel(calls(files)),
      [SandboxTools.extension(), Files.extension(), SandboxFiles.extension()],
      Layer.merge(sandboxes.layer, Layer.succeed(FileStore.FileStore, store)),
    );
    sandboxes.connect(opened.serve);
    const say = (content: string) =>
      opened.root.submit({ type: "input", content }).pipe(
        Effect.flatMap((submission) => submission.await),
        Effect.timeout("5 seconds"),
      );
    return { opened, sandboxes, store, files, say };
  });

describe("SandboxFiles", () => {
  it.live("a command finds the files it names under /files, and only those are copied", () =>
    Effect.gen(function* () {
      const { opened, sandboxes, files, say } = yield* fixture(
        [
          { name: "notes.txt", content: "buy milk" },
          { name: "unused.txt", content: "never read" },
        ],
        ([notes]) => ({
          plain: { tool: "bash", args: { command: "cat /etc/hostname" } },
          notes: { tool: "bash", args: { command: `cat /files/${notes!.id}/notes.txt` } },
          again: { tool: "bash", args: { command: `cat /files/${notes!.id}/notes.txt` } },
          gone: { tool: "bash", args: { command: "cat /files/file_none/x.txt" } },
        }),
      );
      // A command that names no file starts nothing for them.
      yield* say("plain");
      yield* say("notes");
      yield* say("again");
      yield* say("gone");
      const results = yield* toolResults(opened.root);
      assert.deepStrictEqual(
        results.map((result) => textOf(result)),
        [
          "cat: /etc/hostname: No such file\n\n[exit code 1]",
          "buy milk\n[exit code 0]",
          "buy milk\n[exit code 0]",
          // A file the store lacks is not there, and the command says so itself.
          "cat: /files/file_none/x.txt: No such file\n\n[exit code 1]",
        ],
      );
      assert.strictEqual(sandboxes.made(), 1);
      assert.strictEqual(SandboxFiles.pathOf(files[0]!), `/files/${files[0]!.id}/notes.txt`);
      yield* opened.close;
    }),
  );

  it.live("read_file and send_file take a path of the sandbox, and store the file there", () =>
    Effect.gen(function* () {
      const { opened, store, say } = yield* fixture([], () => ({
        draw: { tool: "bash", args: { command: "draw /work/chart.png" } },
        look: { tool: "read_file", args: { file: "/work/chart.png" } },
        send: { tool: "send_file", args: { file: "/work/chart.png", caption: "The chart" } },
        missing: { tool: "read_file", args: { file: "/work/none.png" } },
      }));
      yield* say("draw");
      yield* say("look");
      yield* say("send");
      yield* say("missing");
      const [, looked, sent, missing] = yield* toolResults(opened.root);
      const [shown] = looked!.content;
      assert.strictEqual(shown?.type, "file");
      const chart = shown?.type === "file" ? shown.file : undefined;
      assert.deepInclude(chart, { name: "chart.png", mediaType: "image/png", size: PNG.length });
      assert.deepStrictEqual(yield* Stream.mkUint8Array(store.read(chart!.id)), PNG);
      // Each call stores the file as it was then: another call, another file.
      // SAFETY: the details of `send_file` are `SendFileDetails`.
      const details = sent!.details as Files.SendFileDetails;
      assert.strictEqual(details.caption, "The chart");
      assert.deepInclude(details.files[0], { name: "chart.png", mediaType: "image/png" });
      assert.notStrictEqual(details.files[0]!.id, chart!.id);
      assert.isTrue(missing!.isError);
      assert.strictEqual(textOf(missing), "No file at /work/none.png in the sandbox.");
      yield* opened.close;
    }),
  );

  it.live("a path under /files names the file the store already has", () =>
    Effect.gen(function* () {
      const { opened, files, say } = yield* fixture(
        [{ name: "notes.txt", content: "buy milk" }],
        ([notes]) => ({
          send: { tool: "send_file", args: { file: `/files/${notes!.id}/notes.txt` } },
          early: { tool: "read_file", args: { file: "/work/chart.png" } },
          id: { tool: "read_file", args: { file: notes!.id } },
        }),
      );
      // Before any command there is no sandbox, and looking for a file makes none.
      yield* say("early");
      yield* say("send");
      yield* say("id");
      const [early, sent, byId] = yield* toolResults(opened.root);
      assert.strictEqual(textOf(early), "No file at /work/chart.png: there is no sandbox yet.");
      // SAFETY: the details of `send_file` are `SendFileDetails`.
      assert.deepStrictEqual((sent!.details as Files.SendFileDetails).files, [files[0]!]);
      assert.include(textOf(byId), "buy milk");
      yield* opened.close;
    }),
  );

  it.live("a file is where its line says, and a command that names its directory finds it", () =>
    Effect.gen(function* () {
      const { opened, files, say } = yield* fixture(
        [{ name: "data[1].csv", content: "a,b" }],
        ([data]) => ({
          enter: { tool: "bash", args: { command: `cat ${SandboxFiles.pathOf(data!)}` } },
          list: { tool: "bash", args: { command: "cat x", cwd: `/files/${data!.id}` } },
          after: { tool: "read_file", args: { file: SandboxFiles.pathOf(data!) } },
        }),
      );
      const [data] = files;
      // The line a model reads holds no brackets, so neither does the path it writes from it.
      assert.strictEqual(SandboxFiles.pathOf(data!), `/files/${data!.id}/data 1 .csv`);
      assert.include(fileLine(data!), `${data!.id}: data 1 .csv`);
      yield* say("list");
      yield* say("after");
      const [, read] = yield* toolResults(opened.root);
      // The directory alone placed the file: the sandbox has it, and the path names the store's own.
      assert.include(textOf(read), "a,b");
      yield* opened.close;
    }),
  );

  it.live(
    "a placed file that a command changed is stored as a new one, and a relative path is no file",
    () =>
      Effect.gen(function* () {
        const { opened, files, say } = yield* fixture(
          [{ name: "notes.txt", content: "buy milk" }],
          ([notes]) => ({
            place: { tool: "bash", args: { command: `cat ${SandboxFiles.pathOf(notes!)}` } },
            change: { tool: "bash", args: { command: `draw ${SandboxFiles.pathOf(notes!)}` } },
            send: { tool: "send_file", args: { file: SandboxFiles.pathOf(notes!) } },
            relative: { tool: "read_file", args: { file: "work/chart.png" } },
          }),
        );
        yield* say("place");
        yield* say("change");
        yield* say("send");
        yield* say("relative");
        const [, , sent, relative] = yield* toolResults(opened.root);
        // SAFETY: the details of `send_file` are `SendFileDetails`.
        const [changed] = (sent!.details as Files.SendFileDetails).files;
        assert.notStrictEqual(changed!.id, files[0]!.id);
        assert.deepInclude(changed, { name: "notes.txt", size: PNG.length });
        assert.isTrue(relative!.isError);
        assert.strictEqual(
          textOf(relative),
          "work/chart.png is not an absolute path: name a file of the sandbox from /.",
        );
        yield* opened.close;
      }),
  );

  it.live("place copies a file once, and capture stores one under its key", () =>
    Effect.gen(function* () {
      const sandboxes = yield* MemorySandbox.make(interpreter);
      const store = FileStore.make(FileStore.makeMemoryBackend());
      const moves = Effect.gen(function* () {
        const provider = yield* SandboxProvider;
        const sandbox = yield* provider.connect(yield* provider.ensure("session"));
        let writes = 0;
        const counting = {
          ...sandbox,
          write: <E, R>(path: string, content: Stream.Stream<Uint8Array, E, R>) => {
            writes++;
            return sandbox.write(path, content);
          },
        };
        const notes = yield* store.put({
          name: "../my notes.txt",
          content: new TextEncoder().encode("buy milk"),
        });
        const path = yield* SandboxFiles.place(counting, notes);
        assert.strictEqual(path, `/files/${notes.id}/my notes.txt`);
        assert.strictEqual(yield* SandboxFiles.place(counting, notes), path);
        assert.strictEqual(writes, 1);
        assert.deepStrictEqual(
          Option.map(yield* sandbox.readFile(path), (bytes) => new TextDecoder().decode(bytes)),
          Option.some("buy milk"),
        );

        yield* sandbox.writeFile("/work/out.csv", "a,b\n1,2\n");
        const first = yield* SandboxFiles.capture(sandbox, "/work/out.csv", {
          idempotencyKey: "call-1",
        });
        assert.deepInclude(first, { name: "out.csv", mediaType: "text/csv", size: 8 });
        // The file changed; the same key still answers what it stored first.
        yield* sandbox.writeFile("/work/out.csv", "changed");
        assert.deepStrictEqual(
          yield* SandboxFiles.capture(sandbox, "/work/out.csv", { idempotencyKey: "call-1" }),
          first,
        );
        const named = yield* SandboxFiles.capture(sandbox, "/work/out.csv", { name: "sales.csv" });
        assert.deepInclude(named, { name: "sales.csv", size: 7 });
        const missing = yield* Effect.flip(SandboxFiles.capture(sandbox, "/work/none"));
        assert.strictEqual(missing._tag, "SandboxError");
      });
      yield* moves.pipe(
        Effect.provide(sandboxes.layer),
        Effect.provideService(FileStore.FileStore, store),
      );
    }),
  );
});
