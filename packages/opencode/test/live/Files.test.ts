/**
 * Live turns with files, against `claude-haiku-5-5` and `gemini-3.8-flash` through `OpencodeModels.layer` and the
 * real `fetch`: an image and a PDF whose bytes go with the request, in a user message and in a tool result. Each file holds
 * something the question does not, so an answer shows the provider read the bytes. Opt-in: it runs only under
 * `bun run --cwd packages/opencode test:live`, and each model is skipped without its key.
 */
import { deflateSync } from "node:zlib";
import { assert, describe, it } from "@effect/vitest";
import { anthropic, google } from "@opencode/ai/providers";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Layer from "effect/Layer";
import {
  type AssistantMessage,
  FileId,
  type FileRef,
  type Message,
} from "@effect-durable-harness/core/Message";
import type { GenerateRequest } from "@effect-durable-harness/core/Models";
import * as OpencodeModels from "@effect-durable-harness/opencode/OpencodeModels";
import { collect, gemini38, haiku55 } from "../support/Models.ts";

const CRC_TABLE = Array.from({ length: 256 }, (_, index) => {
  let value = index;
  for (let bit = 0; bit < 8; bit++) value = value & 1 ? 0xedb88320 ^ (value >>> 1) : value >>> 1;
  return value >>> 0;
});

const crc32 = (bytes: Uint8Array): number => {
  let crc = 0xffffffff;
  for (const byte of bytes) crc = CRC_TABLE[(crc ^ byte) & 0xff]! ^ (crc >>> 8);
  return (crc ^ 0xffffffff) >>> 0;
};

const be32 = (value: number): Array<number> => [
  (value >>> 24) & 0xff,
  (value >>> 16) & 0xff,
  (value >>> 8) & 0xff,
  value & 0xff,
];

const chunk = (type: string, data: Uint8Array): Array<number> => {
  const body = [...Array.from(type, (char) => char.charCodeAt(0)), ...data];
  return [...be32(data.length), ...body, ...be32(crc32(Uint8Array.from(body)))];
};

/** A square PNG of one colour. */
const png = (side: number, [red, green, blue]: readonly [number, number, number]): Uint8Array => {
  const row = [0, ...Array.from({ length: side }, () => [red, green, blue]).flat()];
  const pixels = Uint8Array.from(Array.from({ length: side }, () => row).flat());
  return Uint8Array.from([
    0x89,
    0x50,
    0x4e,
    0x47,
    0x0d,
    0x0a,
    0x1a,
    0x0a,
    ...chunk("IHDR", Uint8Array.from([...be32(side), ...be32(side), 8, 2, 0, 0, 0])),
    ...chunk("IDAT", deflateSync(pixels)),
    ...chunk("IEND", new Uint8Array()),
  ]);
};

/** A one-page PDF that says `text`. */
const pdf = (text: string): Uint8Array => {
  const stream = `BT /F1 24 Tf 72 700 Td (${text}) Tj ET`;
  const objects = [
    "<< /Type /Catalog /Pages 2 0 R >>",
    "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>",
    `<< /Length ${stream.length} >>\nstream\n${stream}\nendstream`,
    "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
  ];
  let body = "%PDF-1.4\n";
  const offsets: Array<number> = [];
  for (const [index, object] of objects.entries()) {
    offsets.push(body.length);
    body += `${index + 1} 0 obj\n${object}\nendobj\n`;
  }
  const xref = body.length;
  body += `xref\n0 ${objects.length + 1}\n0000000000 65535 f \n`;
  for (const offset of offsets) body += `${String(offset).padStart(10, "0")} 00000 n \n`;
  body += `trailer\n<< /Size ${objects.length + 1} /Root 1 0 R >>\nstartxref\n${xref}\n%%EOF\n`;
  return new TextEncoder().encode(body);
};

/** The bytes a hook would load for the request, by the ID of their file. */
const files = new Map<FileId, Uint8Array>();

/** A file of `bytes`, loaded for the request. */
const loaded = (id: string, name: string, mediaType: string, bytes: Uint8Array) => {
  const file: FileRef = { id: FileId.make(id), name, mediaType, size: bytes.length };
  files.set(file.id, bytes);
  return { type: "file" as const, file };
};

const square = loaded("file_square", "square.png", "image/png", png(64, [255, 0, 0]));
const letter = loaded(
  "file_letter",
  "letter.pdf",
  "application/pdf",
  pdf("The secret word is PAPAYA."),
);
const sheet: FileRef = {
  id: FileId.make("file_sheet"),
  name: "sales.xlsx",
  mediaType: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  size: 20_480,
};

const system: Message = {
  role: "system",
  content: "Answer in one short sentence.",
  timestamp: 1,
};

const fromPerson: ReadonlyArray<Message> = [
  system,
  {
    role: "user",
    content: [
      {
        type: "text",
        text: "What colour is the square in the image, what is the secret word in the PDF, and what is the name of the third file I attached?",
      },
      square,
      letter,
      // Nobody loaded this one: the model is told of it in a line.
      { type: "file", file: sheet },
    ],
    timestamp: 2,
  },
];

const textOf = (message: AssistantMessage): string =>
  message.content.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("");

const call: AssistantMessage = {
  role: "assistant",
  content: [{ type: "toolCall", id: "call_1", name: "read_file", arguments: { file: "x" } }],
  api: "",
  provider: "",
  model: "",
  usage: {
    input: 0,
    output: 0,
    cacheRead: 0,
    cacheWrite: 0,
    totalTokens: 0,
    cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
  },
  stopReason: "toolUse",
  timestamp: 3,
};

/** The same files, as what a tool answered. */
const fromTool = (model: OpencodeModels.OpencodeModel): ReadonlyArray<Message> => [
  {
    ...system,
    toolsAdded: [
      {
        name: "read_file",
        description: "Reads a file.",
        parameters: {
          type: "object",
          properties: { file: { type: "string" } },
          required: ["file"],
          additionalProperties: false,
        },
      },
    ],
  },
  {
    role: "user",
    content: "Read the files, then tell me the square's colour and the secret word.",
    timestamp: 2,
  },
  { ...call, api: model.api, provider: model.provider, model: model.id },
  {
    role: "toolResult",
    toolCallId: "call_1",
    toolName: "read_file",
    content: [{ type: "text", text: "The files follow." }, square, letter],
    isError: false,
    timestamp: 4,
  },
];

const cases = [
  {
    name: "claude-haiku-5-5",
    key: process.env["ANTHROPIC_API_KEY"],
    make: (apiKey: string): OpencodeModels.OpencodeModel => ({
      ...haiku55,
      input: ["text", "image", "pdf"],
      model: anthropic({ apiKey }).model(haiku55.id),
    }),
  },
  {
    name: "gemini-3.8-flash",
    key: process.env["GOOGLE_GENERATIVE_AI_API_KEY"],
    make: (apiKey: string): OpencodeModels.OpencodeModel => ({
      ...gemini38,
      input: ["text", "image", "pdf"],
      model: google({ apiKey }).model(gemini38.id),
    }),
  },
];

for (const { name, key, make } of cases) {
  describe.skipIf(key === undefined)(`live files (${name})`, () => {
    const model = make(key ?? "");
    const ask = (messages: ReadonlyArray<Message>) => {
      const request: GenerateRequest = { messages, files, options: {} };
      return collect(model, request).pipe(
        Effect.provide(OpencodeModels.layer([model]).pipe(Layer.provide(FetchHttpClient.layer))),
        Effect.map(({ terminal }) => {
          assert.isUndefined(terminal.errorMessage, terminal.errorMessage);
          return textOf(terminal).toLowerCase();
        }),
      );
    };

    it.live(
      "reads an image and a PDF a person attached, and knows of a file it was not sent",
      () =>
        Effect.gen(function* () {
          const answer = yield* ask(fromPerson);
          assert.include(answer, "red");
          assert.include(answer, "papaya");
          assert.include(answer, "sales.xlsx");
        }),
      90_000,
    );

    it.live(
      "reads an image and a PDF a tool answered with",
      () =>
        Effect.gen(function* () {
          const answer = yield* ask(fromTool(model));
          assert.include(answer, "red");
          assert.include(answer, "papaya");
        }),
      90_000,
    );
  });
}
