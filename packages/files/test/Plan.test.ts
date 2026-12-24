import { assert, describe, it } from "@effect/vitest";
import { FileId, type FileRef } from "@effect-durable-harness/core/Message";
import { type Budget, DEFAULT_BUDGETS, type Kind, kindOf, plan } from "../src/internal/plan.ts";

let files = 0;
const file = (mediaType: string, size = 100): FileRef => ({
  id: FileId.make(`file_${++files}`),
  name: `f${files}`,
  mediaType,
  size,
});

const VISION = ["text", "image", "pdf"] as const;

const budgets = (kind: Kind, budget: Partial<Budget>): Record<Kind, Budget> => ({
  ...DEFAULT_BUDGETS,
  [kind]: { ...DEFAULT_BUDGETS[kind], ...budget },
});

/** `L` for a loaded file and `-` for a line, one per file. */
const loadedOf = (decisions: ReturnType<typeof plan>): string =>
  decisions.map((decision) => (decision._tag === "Load" ? "L" : "-")).join("");

const notes = (decisions: ReturnType<typeof plan>) =>
  decisions.map((decision) => (decision._tag === "Load" ? decision.kind : decision.note));

describe("kindOf", () => {
  it("is the kind a request carries a type as", () => {
    assert.strictEqual(kindOf("image/png"), "image");
    assert.strictEqual(kindOf("image/webp"), "image");
    assert.strictEqual(kindOf("application/pdf"), "pdf");
    assert.strictEqual(kindOf("text/csv"), "text");
    assert.strictEqual(kindOf("application/json"), "text");
    assert.strictEqual(kindOf("application/ld+json"), "text");
    assert.strictEqual(kindOf("image/svg+xml"), "text");
    // An image a provider does not take, and files no request carries.
    assert.isUndefined(kindOf("image/heic"));
    assert.isUndefined(kindOf("application/zip"));
    assert.isUndefined(kindOf("application/octet-stream"));
  });
});

describe("plan", () => {
  it("loads what the model reads and leaves a line for the rest, with why", () => {
    const all = [
      file("image/png"),
      file("application/pdf"),
      file("text/plain"),
      file("application/zip"),
    ];
    assert.deepStrictEqual(notes(plan(all, VISION, DEFAULT_BUDGETS)), [
      "image",
      "pdf",
      "text",
      undefined,
    ]);
    assert.deepStrictEqual(notes(plan(all, ["text", "image"], DEFAULT_BUDGETS)), [
      "image",
      "this model cannot read PDF files; tell the user",
      "text",
      undefined,
    ]);
    assert.deepStrictEqual(notes(plan(all, ["text"], DEFAULT_BUDGETS)), [
      "this model cannot read images; tell the user",
      "this model cannot read PDF files; tell the user",
      "text",
      undefined,
    ]);
  });

  it("leaves a file over its kind's size as a line that says what to do", () => {
    const large = [
      file("image/jpeg", 4 * 1024 * 1024),
      file("application/pdf", 4 * 1024 * 1024),
      file("text/csv", 33 * 1024),
      file("text/csv", 32 * 1024),
    ];
    assert.deepStrictEqual(notes(plan(large, VISION, DEFAULT_BUDGETS)), [
      "too large to view",
      "too large to view",
      "call read_file to read it",
      "text",
    ]);
  });

  it("past a limit, the oldest give way until half are left", () => {
    const images = Array.from({ length: 9 }, () => file("image/png"));
    const four = budgets("image", { maxFiles: 4 });
    assert.strictEqual(loadedOf(plan(images.slice(0, 4), VISION, four)), "LLLL");
    // The fifth crosses the limit: two are left.
    assert.strictEqual(loadedOf(plan(images.slice(0, 5), VISION, four)), "---LL");
    // The next two join without another file giving way.
    assert.strictEqual(loadedOf(plan(images.slice(0, 6), VISION, four)), "---LLL");
    assert.strictEqual(loadedOf(plan(images.slice(0, 7), VISION, four)), "---LLLL");
    assert.strictEqual(loadedOf(plan(images.slice(0, 8), VISION, four)), "------LL");
    assert.strictEqual(
      notes(plan(images.slice(0, 5), VISION, four))[0],
      "no longer shown; call read_file to see it again",
    );
  });

  it("counts bytes as it counts files, and each kind on its own", () => {
    const mixed = [
      file("image/png", 60),
      file("application/pdf", 60),
      file("image/png", 60),
      file("text/plain", 60),
      file("image/png", 60),
    ];
    // 180 bytes of images cross 150: they give way until 75 are left, which is one image.
    assert.strictEqual(loadedOf(plan(mixed, VISION, budgets("image", { maxBytes: 150 }))), "-L-LL");
    // The newest file stays even when it alone is over half the budget.
    assert.strictEqual(
      loadedOf(
        plan(
          [file("image/png", 90), file("image/png", 90)],
          VISION,
          budgets("image", { maxBytes: 100 }),
        ),
      ),
      "-L",
    );
  });

  it("decides a file the same in every longer request, but for giving way", () => {
    const kinds = ["image/png", "application/pdf", "text/plain", "application/zip", "image/jpeg"];
    const sequence = Array.from({ length: 40 }, (_, index) =>
      file(kinds[(index * 7) % kinds.length]!, 10 + ((index * 13) % 50)),
    );
    const tight: Record<Kind, Budget> = {
      image: { maxFiles: 5, maxBytes: 200, maxFileBytes: 55 },
      pdf: { maxFiles: 3, maxBytes: 120, maxFileBytes: 55 },
      text: { maxFiles: 4, maxBytes: 150, maxFileBytes: 55 },
    };
    let before = plan([], VISION, tight);
    for (let length = 1; length <= sequence.length; length++) {
      const now = plan(sequence.slice(0, length), VISION, tight);
      before.forEach((decision, index) => {
        // A line stays a line, and a loaded file is loaded or gave way: none comes back.
        if (decision._tag === "Line") assert.deepStrictEqual(now[index], decision);
        else if (now[index]!._tag === "Line") {
          assert.strictEqual(notes(now)[index], "no longer shown; call read_file to see it again");
        }
      });
      // Whatever changed, changed at or after the oldest file that gave way in this step: before it the two
      // requests are the same.
      const firstChange = before.findIndex((decision, index) => decision._tag !== now[index]!._tag);
      if (firstChange >= 0) {
        assert.isTrue(
          before
            .slice(0, firstChange)
            .every((decision, index) => decision._tag === now[index]!._tag),
        );
      }
      before = now;
    }
  });
});
