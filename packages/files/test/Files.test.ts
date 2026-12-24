import { assert, describe, it } from "@effect/vitest";
import { FileId, type FileRef } from "@effect-durable-harness/core/Message";
import * as FauxModel from "@effect-durable-harness/core/testing/FauxModel";
import * as Effect from "effect/Effect";
import * as Files from "../src/Files.ts";
import { open, pdf, png, utf8 } from "./support.ts";

const block = (file: FileRef) => ({ type: "file" as const, file });
const text = (value: string) => ({ type: "text" as const, text: value });

const DONE = FauxModel.text("done");

describe("Files.loader", () => {
  it.live("sends each file as its model reads it: bytes, text or a line", () =>
    Effect.gen(function* () {
      const { store, say, answer, requests, close } = yield* open([Files.extension()]);
      const photo = yield* store.put({ name: "photo.png", content: png() });
      const report = yield* store.put({ name: "report.pdf", content: pdf() });
      const notes = yield* store.put({ name: "notes.md", content: utf8("# Notes\nbuy milk\n") });
      const archive = yield* store.put({ name: "all.zip", content: utf8("PK\u0003\u0004data") });
      answer(DONE);
      yield* say([text("look"), block(photo), block(report), block(notes), block(archive)]);
      assert.deepStrictEqual(requests, [
        [
          [
            "look",
            `[file ${photo.id}: photo.png (image/png, 29 bytes)]`,
            `<29 bytes of ${photo.id} as image/png>`,
            `[file ${report.id}: report.pdf (application/pdf, 16 bytes)]`,
            `<16 bytes of ${report.id} as application/pdf>`,
            `[file ${notes.id}: notes.md (text/markdown, 17 bytes)]\n# Notes\nbuy milk\n\n[end of file ${notes.id}]`,
            `[file ${archive.id}: all.zip (application/zip, 8 bytes)]`,
          ],
        ],
      ]);
      yield* close;
    }),
  );

  it.live("tells a model what it cannot read, and still sends it text", () =>
    Effect.gen(function* () {
      const { store, say, answer, requests, close } = yield* open([Files.extension()], ["text"]);
      const photo = yield* store.put({ name: "photo.png", content: png() });
      const report = yield* store.put({ name: "report.pdf", content: pdf() });
      const data = yield* store.put({ name: "data.csv", content: utf8("a,b\n1,2\n") });
      answer(DONE);
      yield* say([block(photo), block(report), block(data)]);
      assert.deepStrictEqual(requests[0], [
        [
          `[file ${photo.id}: photo.png (image/png, 29 bytes) — this model cannot read images; tell the user]`,
          `[file ${report.id}: report.pdf (application/pdf, 16 bytes) — this model cannot read PDF files; tell the user]`,
          `[file ${data.id}: data.csv (text/csv, 8 bytes)]\na,b\n1,2\n\n[end of file ${data.id}]`,
        ],
      ]);
      yield* close;
    }),
  );

  it.live("a file it cannot send is a line, and the request goes on", () =>
    Effect.gen(function* () {
      const { store, say, answer, requests, close } = yield* open([
        Files.extension({ budget: { text: { maxFileBytes: 10 } } }),
      ]);
      const removed = yield* store.put({ name: "gone.png", content: png() });
      yield* store.remove(removed.id);
      const never: FileRef = {
        id: FileId.make("file_never"),
        name: "never.pdf",
        mediaType: "application/pdf",
        size: 10,
      };
      // Wider than a provider takes, and a file that says PNG and is not one.
      const wide = yield* store.put({ name: "wide.png", content: png(9000, 10) });
      const fake: FileRef = {
        ...(yield* store.put({ name: "fake", content: utf8("hello") })),
        mediaType: "image/png",
      };
      const long = yield* store.put({ name: "long.txt", content: utf8("0123456789\nmore\n") });
      answer(DONE);
      yield* say([block(removed), block(never), block(wide), block(fake), block(long)]);
      assert.deepStrictEqual(
        requests[0]![0]!.map((line) => line.split(" — ")[1]),
        [
          "no longer available]",
          "no longer available]",
          "too large to view]",
          "its image data cannot be read]",
          "call read_file to read it]",
        ],
      );
      yield* close;
    }),
  );

  it.live("old files give way to new ones, and what came before them is sent the same", () =>
    Effect.gen(function* () {
      const { store, say, answer, requests, close } = yield* open([
        Files.extension({ budget: { image: { maxFiles: 4 } } }),
      ]);
      const photos: Array<FileRef> = [];
      for (let index = 0; index < 6; index++) {
        const photo = yield* store.put({ name: `p${index}.png`, content: png() });
        photos.push(photo);
        answer(DONE);
        yield* say([block(photo)]);
      }
      const loaded = requests.map((request) =>
        request.map((message) => (message.length === 2 ? "L" : "-")).join(""),
      );
      assert.deepStrictEqual(loaded, ["L", "LL", "LLL", "LLLL", "---LL", "---LLL"]);
      assert.deepStrictEqual(requests[4]![0], [
        `[file ${photos[0]!.id}: p0.png (image/png, 29 bytes) — no longer shown; call read_file to see it again]`,
      ]);
      // After the files gave way, a longer request starts as the one before it.
      assert.deepStrictEqual(requests[5]!.slice(0, 5), requests[4]);
      yield* close;
    }),
  );

  it.live("a file that gave way is shown again where it is named again, and only there", () =>
    Effect.gen(function* () {
      const { store, say, answer, requests, close } = yield* open([
        Files.extension({ budget: { image: { maxFiles: 2 } } }),
      ]);
      const photo = (name: string) => store.put({ name: `${name}.png`, content: png() });
      const a = yield* photo("a");
      const b = yield* photo("b");
      const c = yield* photo("c");
      for (const named of [a, b, c, a]) {
        answer(DONE);
        yield* say([block(named)]);
      }
      const bytes = `<29 bytes of ${a.id} as image/png>`;
      const last = requests[3]!;
      assert.match(last[0]![0]!, /a\.png .* no longer shown/u);
      assert.isFalse(last[0]!.includes(bytes));
      assert.strictEqual(last[2]!.length, 2);
      assert.deepStrictEqual(last[3], [`[file ${a.id}: a.png (image/png, 29 bytes)]`, bytes]);
      yield* close;
    }),
  );

  it.live("reads a file named twice once, and leaves a request with no files alone", () =>
    Effect.gen(function* () {
      const { store, say, answer, requests, close } = yield* open([Files.extension()]);
      const photo = yield* store.put({ name: "photo.png", content: png() });
      answer(DONE, DONE);
      yield* say("hello");
      yield* say([block(photo), block(photo)]);
      assert.deepStrictEqual(requests[0], [["hello"]]);
      assert.deepStrictEqual(
        requests[1]![1]!.filter((line) => line.startsWith("<")),
        [`<29 bytes of ${photo.id} as image/png>`, `<29 bytes of ${photo.id} as image/png>`],
      );
      yield* close;
    }),
  );
});

describe("read_file", () => {
  const lines = Array.from({ length: 30 }, (_, index) => `line ${index + 1}`).join("\n");

  it.live("reads a window of a text file's lines and says where it ends", () =>
    Effect.gen(function* () {
      const { store, say, answer, toolResults, close } = yield* open([
        Files.extension({ budget: { text: { maxFileBytes: 10 } } }),
      ]);
      const log = yield* store.put({ name: "app.log", content: utf8(lines) });
      answer(
        FauxModel.toolCall("read_file", { file: log.id, limit: 2 }),
        FauxModel.toolCall("read_file", { file: log.id, offset: 29 }),
        FauxModel.toolCall("read_file", { file: log.id, offset: 40 }),
        DONE,
      );
      yield* say([block(log)]);
      const results = yield* toolResults;
      assert.deepStrictEqual(
        results.map((result) => result.content),
        [
          [
            text(
              "line 1\nline 2\n[lines 1–2 of app.log; more follow: call read_file with offset 3]",
            ),
          ],
          [text("line 29\nline 30\n[lines 29–30 of app.log; the end]")],
          [text("app.log has 30 lines: none from 40.")],
        ],
      );
      assert.isTrue(results.every((result) => !result.isError));
      yield* close;
    }),
  );

  it.live(
    "shows an image again: the result holds the reference, and the next request its bytes",
    () =>
      Effect.gen(function* () {
        const { store, say, answer, requests, toolResults, close } = yield* open([
          Files.extension({ budget: { image: { maxFiles: 2 } } }),
        ]);
        const first = yield* store.put({ name: "first.png", content: png() });
        const others = [
          yield* store.put({ name: "b.png", content: png() }),
          yield* store.put({ name: "c.png", content: png() }),
        ];
        answer(FauxModel.toolCall("read_file", { file: first.id }), DONE);
        yield* say([block(first), ...others.map(block)]);
        // The first image gave way to the other two.
        assert.match(requests[0]![0]![0]!, /no longer shown/u);
        assert.deepStrictEqual((yield* toolResults)[0]!.content, [block(first)]);
        // The result is the newest file of the conversation, so it is loaded.
        assert.deepStrictEqual(requests[1]![1], [
          `[file ${first.id}: first.png (image/png, 29 bytes)]`,
          `<29 bytes of ${first.id} as image/png>`,
        ]);
        yield* close;
      }),
  );

  it.live("answers an error for a file it cannot read or find", () =>
    Effect.gen(function* () {
      const { store, say, answer, toolResults, close } = yield* open([Files.extension()]);
      const archive = yield* store.put({ name: "all.zip", content: utf8("PK\u0003\u0004data") });
      answer(
        FauxModel.toolCall("read_file", { file: archive.id }),
        FauxModel.toolCall("read_file", { file: "file_none" }),
        DONE,
      );
      yield* say("read them");
      const results = yield* toolResults;
      assert.deepStrictEqual(
        results.map((result) => [result.isError, result.content]),
        [
          [
            true,
            [
              text(
                `[file ${archive.id}: all.zip (application/zip, 8 bytes)] cannot be read here: it is neither text, an image nor a PDF.`,
              ),
            ],
          ],
          [true, [text("No file file_none.")]],
        ],
      );
      yield* close;
    }),
  );
});

describe("send_file", () => {
  it.live("records the delivery in the result's details", () =>
    Effect.gen(function* () {
      const { store, say, answer, toolResults, close } = yield* open([Files.extension()]);
      const report = yield* store.put({ name: "report.pdf", content: pdf() });
      answer(
        FauxModel.toolCall("send_file", { file: report.id, caption: "Your report" }),
        FauxModel.toolCall("send_file", { file: report.id }),
        FauxModel.toolCall("send_file", { file: "file_none" }),
        DONE,
      );
      yield* say("send it");
      const results = yield* toolResults;
      assert.deepStrictEqual(
        results.map((result) => [result.isError, result.details]),
        [
          [false, { files: [report], caption: "Your report" }],
          [false, { files: [report] }],
          [true, undefined],
        ],
      );
      assert.deepStrictEqual(results[0]!.content, [
        text(`Sent [file ${report.id}: report.pdf (application/pdf, 16 bytes)] to the user.`),
      ]);
      yield* close;
    }),
  );
});
