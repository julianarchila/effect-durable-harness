import { assert, describe, it } from "@effect/vitest";
import { fileName, MAX_NAME_BYTES } from "../src/internal/name.ts";

const bytes = (text: string) => new TextEncoder().encode(text).length;

describe("fileName", () => {
  it("keeps the last segment of a path, and a name in any script", () => {
    assert.strictEqual(fileName("/home/ada/notes.txt"), "notes.txt");
    assert.strictEqual(fileName("C:\\Users\\ada\\notes.txt"), "notes.txt");
    assert.strictEqual(fileName("informe año (final) ñandú.csv"), "informe año (final) ñandú.csv");
    assert.strictEqual(fileName("data[1].csv"), "data[1].csv");
    assert.strictEqual(fileName("報告書 📊.pdf"), "報告書 📊.pdf");
  });

  it("names a file that has no name", () => {
    assert.strictEqual(fileName(""), "file");
    assert.strictEqual(fileName("dir/"), "file");
    assert.strictEqual(fileName(" \n\t "), "file");
  });

  it("drops what is no text or draws nothing", () => {
    assert.strictEqual(fileName("a\nb\r\nc.txt"), "a b c.txt");
    assert.strictEqual(fileName("evil\u202Etxt.exe"), "evil txt.exe");
    assert.strictEqual(fileName("a\u2028b"), "a b");
    // A surrogate without its pair cannot be written in a header or a URL.
    assert.strictEqual(fileName("a\uD800.txt"), "a.txt");
    assert.strictEqual(fileName("a\uDC00b😀.txt"), "ab😀.txt");
    assert.isTrue(fileName("\uD83D").isWellFormed());
  });

  it("cuts a long name on a character, and keeps its extension", () => {
    const long = fileName(`${"ñ".repeat(300)}.csv`);
    assert.isTrue(long.endsWith(".csv"));
    assert.isAtMost(bytes(long), MAX_NAME_BYTES);
    assert.isAbove(bytes(long), MAX_NAME_BYTES - 4);
    const emoji = fileName("😀".repeat(100));
    assert.isAtMost(bytes(emoji), MAX_NAME_BYTES);
    assert.isTrue(emoji.isWellFormed());
    // A long tail after a dot is part of the name, not an extension.
    assert.isAtMost(bytes(fileName(`a.${"b".repeat(400)}`)), MAX_NAME_BYTES);
  });
});
