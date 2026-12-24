// A file's name as the store keeps it. A name is its sender's, and it travels: into a prompt, an HTTP header and a
// path in a sandbox. It is cleaned once, when the file is stored.

/** The longest name kept, in UTF-8 bytes: what a file system takes, with room for a suffix. */
export const MAX_NAME_BYTES = 200;

const encoder = new TextEncoder();

/** A surrogate without its pair, which is no character: it cannot be written as UTF-8 or in a URL. */
const LONE_SURROGATE = /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/g;

/** Characters that draw nothing or reorder what follows: controls, format characters, line separators. */
const INVISIBLE = /[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]+/gu;

/** `text` cut to `maxBytes` of UTF-8, on a character. */
const clip = (text: string, maxBytes: number): string => {
  let bytes = 0;
  let end = 0;
  for (const char of text) {
    bytes += encoder.encode(char).length;
    if (bytes > maxBytes) break;
    end += char.length;
  }
  return text.slice(0, end);
};

/**
 * The name a file is stored with: the last segment of a path, without characters that are not text or draw
 * nothing, and no longer than `MAX_NAME_BYTES`, keeping its extension.
 */
export const fileName = (name: string): string => {
  const base = name
    .slice(Math.max(name.lastIndexOf("/"), name.lastIndexOf("\\")) + 1)
    .replace(LONE_SURROGATE, "")
    .replace(INVISIBLE, " ")
    .trim();
  if (base.length === 0) return "file";
  if (encoder.encode(base).length <= MAX_NAME_BYTES) return base;
  const dot = base.lastIndexOf(".");
  // An extension is short; a longer tail after a dot is part of the name.
  const extension = dot > 0 && base.length - dot <= 16 ? base.slice(dot) : "";
  const stem = base.slice(0, base.length - extension.length);
  return clip(stem, MAX_NAME_BYTES - encoder.encode(extension).length).trimEnd() + extension;
};
