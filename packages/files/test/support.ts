// A Harness over in-memory storage and an in-memory `FileStore`, with a fake model that records what each request
// carried: the text of a block, `<bytes of ID as TYPE>` for a file's bytes, the line of a file left unloaded.
import { ToolResultEntry } from "@effect-durable-harness/core/Entry";
import type * as Extension from "@effect-durable-harness/core/Extension";
import * as Harness from "@effect-durable-harness/core/Harness";
import {
  type AssistantMessage,
  fileLine,
  type ToolResultMessage,
  type UserContent,
} from "@effect-durable-harness/core/Message";
import * as MemoryAgentStorage from "@effect-durable-harness/core/MemoryAgentStorage";
import type { ResolvedModel } from "@effect-durable-harness/core/Models";
import * as FauxModel from "@effect-durable-harness/core/testing/FauxModel";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Predicate from "effect/Predicate";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as FileStore from "../src/FileStore.ts";

export const FAUX = { provider: "faux", modelId: "faux-1" } as const;

const encoder = new TextEncoder();

export const utf8 = (text: string): Uint8Array => encoder.encode(text);

const u32 = (value: number) => [
  value >>> 24,
  (value >>> 16) & 0xff,
  (value >>> 8) & 0xff,
  value & 0xff,
];

/** The start of a PNG of `width` by `height`: what a store sniffs and a loader measures. */
export const png = (width = 4, height = 4): Uint8Array<ArrayBuffer> =>
  new Uint8Array(
    [
      [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a],
      u32(13),
      Array.from(utf8("IHDR")),
      u32(width),
      u32(height),
      [8, 6, 0, 0, 0],
    ].flat(),
  );

export const pdf = (body = "1 0 obj"): Uint8Array => utf8(`%PDF-1.7\n${body}`);

/** What the model was sent of each user message and tool result of one request, block by block. */
export type Sent = ReadonlyArray<ReadonlyArray<string>>;

export interface Opened {
  readonly root: Harness.Conversation;
  readonly store: FileStore.FileStore["Service"];
  /** One per request, in order. */
  readonly requests: Array<Sent>;
  /** Queues the answers of the next requests. */
  readonly answer: (...answers: ReadonlyArray<AssistantMessage>) => void;
  /** Submits `content` and waits for the turn to end. */
  readonly say: (content: UserContent) => Effect.Effect<void>;
  readonly toolResults: Effect.Effect<Array<ToolResultMessage>>;
  readonly close: Effect.Effect<void>;
}

export const open = (
  extensions: ReadonlyArray<Extension.Any>,
  input: ResolvedModel["input"] = ["text", "image", "pdf"],
): Effect.Effect<Opened> =>
  Effect.gen(function* () {
    const faux = FauxModel.make({ models: [{ id: FAUX.modelId, input }] });
    const requests: Array<Sent> = [];
    const record =
      (answer: AssistantMessage): FauxModel.FauxResponseFactory =>
      (request) =>
        Effect.sync(() => {
          requests.push(
            request.messages.flatMap((message) => {
              if (message.role !== "user" && message.role !== "toolResult") return [];
              if (Predicate.isString(message.content)) return [[message.content]];
              return [
                message.content.flatMap((block) => {
                  if (block.type === "text") return [block.text];
                  if (block.type === "image") return ["<image>"];
                  // As a model service sends a file: its line, then the bytes the request carries for it.
                  const bytes = request.files?.get(block.file.id);
                  const { id, mediaType } = block.file;
                  return bytes === undefined
                    ? [fileLine(block.file)]
                    : [fileLine(block.file), `<${bytes.length} bytes of ${id} as ${mediaType}>`];
                }),
              ];
            }),
          );
          return answer;
        });
    const scope = yield* Scope.make();
    const context = yield* Layer.buildWithScope(
      Harness.layer({ extensions }).pipe(
        Layer.provideMerge(FileStore.layerMemory),
        Layer.provide(faux.layer),
        Layer.provide(MemoryAgentStorage.layer),
      ),
      scope,
    ).pipe(Effect.orDie);
    const harness = Context.get(context, Harness.Harness);
    const root = yield* harness.ensureRoot({ agent: { model: FAUX } }).pipe(Effect.orDie);
    return {
      root,
      store: Context.get(context, FileStore.FileStore),
      requests,
      answer: (...answers) => faux.appendResponses(answers.map(record)),
      say: (content) =>
        root.submit({ type: "input", content }).pipe(
          Effect.flatMap((submission) => submission.await),
          Effect.timeout("5 seconds"),
          Effect.asVoid,
          Effect.orDie,
        ),
      toolResults: Stream.runCollect(root.entries({ order: "ascending" })).pipe(
        Effect.map((entries) =>
          Array.from(entries).flatMap((entry): Array<ToolResultMessage> => {
            const message = entry.model?.[0];
            return ToolResultEntry.is(entry) && message?.role === "toolResult" ? [message] : [];
          }),
        ),
        Effect.orDie,
      ),
      close: Scope.close(scope, Exit.void),
    };
  });
