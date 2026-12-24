// What a file is, read from its bytes: the media types a model is sent natively, and an image's size in pixels.
// A sender's word for these types is never taken: a wrong one would be sent to a provider as that type.

/** The media types assigned only from a file's bytes. */
export const SNIFFED: ReadonlySet<string> = new Set([
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
  "application/pdf",
]);

/** How many leading bytes `sniffMediaType` reads. */
export const HEAD_BYTES = 16;

const startsWith = (bytes: Uint8Array, signature: ReadonlyArray<number>, offset = 0): boolean =>
  bytes.length >= offset + signature.length &&
  signature.every((byte, index) => bytes[offset + index] === byte);

const ascii = (text: string): Array<number> => [...text].map((char) => char.charCodeAt(0));

const PNG = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a];
const JPEG = [0xff, 0xd8, 0xff];
const GIF87 = ascii("GIF87a");
const GIF89 = ascii("GIF89a");
const RIFF = ascii("RIFF");
const WEBP = ascii("WEBP");
const PDF = ascii("%PDF-");

/** The type a file's leading bytes say it is, for the types in `SNIFFED`. */
export const sniffMediaType = (head: Uint8Array): string | undefined => {
  if (startsWith(head, PNG)) return "image/png";
  if (startsWith(head, JPEG)) return "image/jpeg";
  if (startsWith(head, GIF87) || startsWith(head, GIF89)) return "image/gif";
  if (startsWith(head, RIFF) && startsWith(head, WEBP, 8)) return "image/webp";
  if (startsWith(head, PDF)) return "application/pdf";
  return undefined;
};

/** An image's size in pixels. */
export interface ImageSize {
  readonly width: number;
  readonly height: number;
}

const be16 = (bytes: Uint8Array, at: number): number => (bytes[at]! << 8) | bytes[at + 1]!;
const le16 = (bytes: Uint8Array, at: number): number => bytes[at]! | (bytes[at + 1]! << 8);
const le24 = (bytes: Uint8Array, at: number): number => le16(bytes, at) | (bytes[at + 2]! << 16);
const be32 = (bytes: Uint8Array, at: number): number =>
  bytes[at]! * 0x1000000 + ((bytes[at + 1]! << 16) | (bytes[at + 2]! << 8) | bytes[at + 3]!);

/** A JPEG's size is in its first frame header, after segments of any length (an EXIF block, a thumbnail). */
const jpegSize = (bytes: Uint8Array): ImageSize | undefined => {
  let at = 2;
  while (at + 9 < bytes.length) {
    if (bytes[at] !== 0xff) return undefined;
    const marker = bytes[at + 1]!;
    // Fill bytes before a marker, and markers that stand alone.
    if (marker === 0xff) {
      at++;
      continue;
    }
    if (marker === 0xd8 || (marker >= 0xd0 && marker <= 0xd7) || marker === 0x01) {
      at += 2;
      continue;
    }
    // SOF0 to SOF15, but for the tables and the arithmetic-coding marker that share the range.
    const frame =
      marker >= 0xc0 && marker <= 0xcf && marker !== 0xc4 && marker !== 0xc8 && marker !== 0xcc;
    if (frame) return { height: be16(bytes, at + 5), width: be16(bytes, at + 7) };
    at += 2 + be16(bytes, at + 2);
  }
  return undefined;
};

const VP8 = ascii("VP8 ");
const VP8L = ascii("VP8L");
const VP8X = ascii("VP8X");

const webpSize = (bytes: Uint8Array): ImageSize | undefined => {
  if (bytes.length < 30) return undefined;
  if (startsWith(bytes, VP8, 12)) {
    return { width: le16(bytes, 26) & 0x3fff, height: le16(bytes, 28) & 0x3fff };
  }
  if (startsWith(bytes, VP8L, 12)) {
    // The top byte is added, not or-ed: a bit operation would read it as a sign.
    const bits = (bytes[21]! | (bytes[22]! << 8) | (bytes[23]! << 16)) + bytes[24]! * 0x1000000;
    return { width: (bits & 0x3fff) + 1, height: (Math.floor(bits / 0x4000) & 0x3fff) + 1 };
  }
  if (startsWith(bytes, VP8X, 12)) {
    return { width: le24(bytes, 24) + 1, height: le24(bytes, 27) + 1 };
  }
  return undefined;
};

/** The size in pixels of an image of a `SNIFFED` type, read from its header; none when the header is cut short. */
export const imageSize = (bytes: Uint8Array): ImageSize | undefined => {
  switch (sniffMediaType(bytes)) {
    case "image/png":
      return bytes.length < 24 ? undefined : { width: be32(bytes, 16), height: be32(bytes, 20) };
    case "image/gif":
      return bytes.length < 10 ? undefined : { width: le16(bytes, 6), height: le16(bytes, 8) };
    case "image/jpeg":
      return jpegSize(bytes);
    case "image/webp":
      return webpSize(bytes);
    default:
      return undefined;
  }
};

/** Types by a name's extension, for a file whose sender named none. None of `SNIFFED` is here. */
const BY_EXTENSION = new Map<string, string>(
  Object.entries({
    txt: "text/plain",
    log: "text/plain",
    md: "text/markdown",
    csv: "text/csv",
    tsv: "text/tab-separated-values",
    html: "text/html",
    htm: "text/html",
    css: "text/css",
    xml: "application/xml",
    json: "application/json",
    jsonl: "application/x-ndjson",
    yaml: "application/yaml",
    yml: "application/yaml",
    toml: "application/toml",
    js: "text/javascript",
    mjs: "text/javascript",
    ts: "text/typescript",
    tsx: "text/typescript",
    py: "text/x-python",
    sh: "text/x-shellscript",
    sql: "application/sql",
    svg: "image/svg+xml",
    heic: "image/heic",
    zip: "application/zip",
    docx: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    xlsx: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    pptx: "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    mp3: "audio/mpeg",
    wav: "audio/wav",
    mp4: "video/mp4",
  }),
);

/** The type a name's extension stands for, if it is a known one. */
export const extensionMediaType = (name: string): string | undefined => {
  const dot = name.lastIndexOf(".");
  return dot < 0 ? undefined : BY_EXTENSION.get(name.slice(dot + 1).toLowerCase());
};

/** A media type as RFC 6838 writes one: two names of letters, digits and a few signs. */
const MEDIA_TYPE = /^[a-z0-9][a-z0-9!#$&^_.+-]{0,126}\/[a-z0-9][a-z0-9!#$&^_.+-]{0,126}$/;

/**
 * A media type without its parameters, in lower case: `text/plain; charset=utf-8` is `text/plain`. None for text
 * that is no media type: a sender's word is kept, shown to a model and sent back in a header, so it must be one.
 */
export const essence = (mediaType: string): string | undefined => {
  const stated = (mediaType.split(";")[0] ?? "").trim().toLowerCase();
  return MEDIA_TYPE.test(stated) ? stated : undefined;
};

const UNKNOWN = "application/octet-stream";

/**
 * A file's media type. The bytes decide for the types in `SNIFFED`; a sender that names one of them for other bytes
 * is not believed. Otherwise the sender's type stands, then the extension's. `application/octet-stream` is a sender
 * saying it does not know, so the extension is asked first.
 */
export const mediaTypeOf = (
  head: Uint8Array,
  name: string,
  declared: string | undefined,
): string => {
  const sniffed = sniffMediaType(head);
  if (sniffed !== undefined) return sniffed;
  const stated = declared === undefined ? undefined : essence(declared);
  if (stated !== undefined && stated !== UNKNOWN && !SNIFFED.has(stated)) return stated;
  return extensionMediaType(name) ?? UNKNOWN;
};
