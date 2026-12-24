// Which of a request's files carry their bytes: a pure decision over the files in transcript order, the model and
// the budgets. It reads no bytes, so a request that loads nothing costs nothing.
//
// The decision depends only on the files before and at each one, so two requests of one context agree on every
// file they share, and a file that gave way stays out: a provider's prompt cache holds up to the point where a
// budget was last crossed. A compaction starts the count again, as it starts the cache again.
import type { FileRef } from "@effect-durable-harness/core/Message";
import type { ResolvedModel } from "@effect-durable-harness/core/Models";

/** What a request can carry of a file: bytes of an image or a PDF, or a text file's text. */
export type Kind = "image" | "pdf" | "text";

const IMAGES: ReadonlySet<string> = new Set(["image/png", "image/jpeg", "image/gif", "image/webp"]);

const TEXT: ReadonlySet<string> = new Set([
  "application/json",
  "application/x-ndjson",
  "application/xml",
  "application/yaml",
  "application/toml",
  "application/sql",
  "application/javascript",
  "image/svg+xml",
]);

/** The kind a media type is loaded as, or none for a file no request carries. */
export const kindOf = (mediaType: string): Kind | undefined => {
  if (IMAGES.has(mediaType)) return "image";
  if (mediaType === "application/pdf") return "pdf";
  if (mediaType.startsWith("text/") || TEXT.has(mediaType)) return "text";
  return mediaType.endsWith("+json") || mediaType.endsWith("+xml") ? "text" : undefined;
};

/** The limits of one kind. The newest file of a kind is loaded whatever they are, if it is no larger than `maxFileBytes`. */
export interface Budget {
  /** How many loaded files a request carries before the oldest give way, until half are left. */
  readonly maxFiles: number;
  /** How many bytes of loaded files a request carries before the oldest give way, until half are left. */
  readonly maxBytes: number;
  /** The largest file loaded; a larger one is only its line. */
  readonly maxFileBytes: number;
}

const MiB = 1024 * 1024;

/**
 * The default budgets. An image's limit is a provider's 5 MiB of base64; a PDF's is lower, for its pages count as
 * images too. Together they stay under a provider's 32 MB for a whole request, which carries them as base64, and
 * every request reads them from the store again.
 */
export const DEFAULT_BUDGETS: Readonly<Record<Kind, Budget>> = {
  image: { maxFiles: 20, maxBytes: 10 * MiB, maxFileBytes: 3.75 * MiB },
  pdf: { maxFiles: 5, maxBytes: 6 * MiB, maxFileBytes: 3.5 * MiB },
  text: { maxFiles: 50, maxBytes: 256 * 1024, maxFileBytes: 32 * 1024 },
};

/** What a request carries of one file: its bytes as `kind`, or its line, with why. */
export type Decision =
  | { readonly _tag: "Load"; readonly kind: Kind }
  | { readonly _tag: "Line"; readonly note: string | undefined };

/** Why a file is only its line, as the model reads it. */
export const Note = {
  unsupported: (kind: "image" | "pdf") =>
    `this model cannot read ${kind === "image" ? "images" : "PDF files"}; tell the user`,
  tooLarge: "too large to view",
  unreadable: "its image data cannot be read",
  readIt: "call read_file to read it",
  gaveWay: "no longer shown; call read_file to see it again",
  gone: "no longer available",
  failed: "could not be loaded",
} as const;

const line = (note?: string): Decision => ({ _tag: "Line", note });

/**
 * The decision for each of `files`, which are a request's files in transcript order.
 */
export const plan = (
  files: ReadonlyArray<FileRef>,
  input: ResolvedModel["input"],
  budgets: Readonly<Record<Kind, Budget>>,
): Array<Decision> => {
  const decisions: Array<Decision> = [];
  /** The loaded files of each kind, oldest first, by their index in `files`. */
  const loaded: Record<Kind, Array<number>> = { image: [], pdf: [], text: [] };
  const bytes: Record<Kind, number> = { image: 0, pdf: 0, text: 0 };
  for (const [index, file] of files.entries()) {
    const kind = kindOf(file.mediaType);
    if (kind === undefined) {
      decisions.push(line());
      continue;
    }
    if (kind !== "text" && !input.includes(kind)) {
      decisions.push(line(Note.unsupported(kind)));
      continue;
    }
    const budget = budgets[kind];
    if (file.size > budget.maxFileBytes) {
      decisions.push(line(kind === "text" ? Note.readIt : Note.tooLarge));
      continue;
    }
    decisions.push({ _tag: "Load", kind });
    const live = loaded[kind];
    live.push(index);
    bytes[kind] += file.size;
    if (live.length <= budget.maxFiles && bytes[kind] <= budget.maxBytes) continue;
    // Past a limit, the oldest give way until half of each is left: the next files then join without moving the
    // point from which a request differs from the one before.
    while (
      live.length > 1 &&
      (live.length > Math.floor(budget.maxFiles / 2) || bytes[kind] > budget.maxBytes / 2)
    ) {
      // SAFETY: `live` holds more than one index, each of a file in `files`.
      const oldest = live.shift()!;
      bytes[kind] -= files[oldest]!.size;
      decisions[oldest] = line(Note.gaveWay);
    }
  }
  return decisions;
};
