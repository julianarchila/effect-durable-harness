import { assert, describe, it } from "@effect/vitest";
import * as Lines from "../src/internal/lines.ts";

/** Reads `chunks` into a window and answers what it kept. */
const read = (chunks: ReadonlyArray<string>, offset = 1, limit = 100, maxChars = 10_000) => {
  const window = Lines.window(offset, limit, maxChars);
  for (const chunk of chunks) {
    if (window.more) break;
    Lines.scan(window, chunk);
  }
  Lines.finish(window);
  return { lines: window.lines, more: window.more, total: window.line - 1 };
};

describe("a window of lines", () => {
  it("is the same however the text is cut into chunks", () => {
    const whole = "one\ntwo\r\nthree\n\nfive";
    const expected = { lines: ["one", "two", "three", "", "five"], more: false, total: 5 };
    assert.deepStrictEqual(read([whole]), expected);
    assert.deepStrictEqual(read([...whole]), expected);
    assert.deepStrictEqual(read(["one\ntw", "o\r", "\nthree\n", "\nfi", "ve"]), expected);
  });

  it("counts a last line with or without a line break after it", () => {
    assert.deepStrictEqual(read(["a\nb\n"]), { lines: ["a", "b"], more: false, total: 2 });
    assert.deepStrictEqual(read(["a\nb"]), { lines: ["a", "b"], more: false, total: 2 });
    assert.deepStrictEqual(read([""]), { lines: [], more: false, total: 0 });
    assert.deepStrictEqual(read(["\n"]), { lines: [""], more: false, total: 1 });
  });

  it("starts at the offset and stops at the limit, saying whether the file goes on", () => {
    const text = "1\n2\n3\n4\n5\n";
    assert.deepStrictEqual(read([text], 2, 2), { lines: ["2", "3"], more: true, total: 4 });
    assert.deepStrictEqual(read([text], 4, 2), { lines: ["4", "5"], more: false, total: 5 });
    assert.deepStrictEqual(read([text], 6, 2), { lines: [], more: false, total: 5 });
    // A last line before the window counts, with no line break after it.
    assert.deepStrictEqual(read(["1\n2\n3"], 6, 2), { lines: [], more: false, total: 3 });
  });

  it("stops at the characters it may keep", () => {
    const result = read(["aaaa\nbbbb\ncccc\n"], 1, 100, 9);
    assert.deepStrictEqual(result.lines, ["aaaa", "bbbb"]);
    assert.isTrue(result.more);
  });

  it("splits a line longer than the longest into lines, so all of it can be read", () => {
    const max = Lines.MAX_LINE_CHARS;
    const long = "x".repeat(max + 500);
    assert.deepStrictEqual(read([`${long}\nshort\n`]), {
      lines: ["x".repeat(max), "x".repeat(500), "short"],
      more: false,
      total: 3,
    });
    // A line of exactly the longest length is one line.
    assert.strictEqual(read([`${"x".repeat(max)}\n`]).total, 1);
    // A file with no line break at all is read by the same offsets, in as many chunks as it comes.
    const chunks = Array.from({ length: 50 }, () => "y".repeat(1000));
    assert.strictEqual(read(chunks, 1, 1000, 1_000_000).total, 25);
    const window = read(chunks, 3, 2, 1_000_000);
    assert.deepStrictEqual(window.lines, ["y".repeat(max), "y".repeat(max)]);
    assert.isTrue(window.more);
    // A split line before the window is not kept.
    assert.deepStrictEqual(read([`${long}\nshort\n`], 3).lines, ["short"]);
  });

  it("does not split a line inside a character", () => {
    const max = Lines.MAX_LINE_CHARS;
    const result = read([`${"a".repeat(max - 1)}😀b`]);
    assert.deepStrictEqual(result.lines, ["a".repeat(max - 1), "😀b"]);
    assert.isTrue(result.lines.every((line) => line.isWellFormed()));
  });
});
