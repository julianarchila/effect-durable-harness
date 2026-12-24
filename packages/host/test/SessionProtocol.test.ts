import { describe, it } from "@effect/vitest";
import { strictEqual } from "@effect/vitest/utils";
import * as Schema from "effect/Schema";
import { ClientCommand, ConversationWindow, MAX_SUBMIT_FILES } from "../src/SessionProtocol.ts";

const valid = Schema.is(ConversationWindow);

describe("SessionProtocol.ConversationWindow", () => {
  it("accepts the bounds the kernel accepts", () => {
    strictEqual(valid({}), true);
    strictEqual(valid({ min: 10 }), true);
    strictEqual(valid({ max: 50 }), true);
    strictEqual(valid({ min: 20, max: 20 }), true);
  });

  it("refuses max below min, also below the kernel's default min", () => {
    strictEqual(valid({ min: 150, max: 100 }), false);
    strictEqual(valid({ max: 10 }), false);
  });
});

describe("SessionProtocol.ClientCommand submit", () => {
  const command = Schema.is(ClientCommand);
  const submit = (fields: { readonly content: string; readonly files?: ReadonlyArray<string> }) =>
    command({ type: "submit", requestId: "r1", conversationId: 1, ...fields });

  it("takes text, files or both", () => {
    strictEqual(submit({ content: "hello" }), true);
    strictEqual(submit({ content: "look", files: ["file_1", "file_2"] }), true);
    strictEqual(submit({ content: "", files: ["file_1"] }), true);
  });

  it("refuses a prompt with neither, an empty ID and more files than a prompt takes", () => {
    strictEqual(submit({ content: "" }), false);
    strictEqual(submit({ content: "", files: [] }), false);
    strictEqual(submit({ content: "look", files: [""] }), false);
    const ids = Array.from({ length: MAX_SUBMIT_FILES + 1 }, (_, index) => `file_${index}`);
    strictEqual(submit({ content: "look", files: ids.slice(1) }), true);
    strictEqual(submit({ content: "look", files: ids }), false);
  });
});
