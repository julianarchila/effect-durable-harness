// A window of a text file's lines, read as the text passes: nothing but the window is kept. A line longer than
// `MAX_LINE_CHARS` counts as several, so a file with no line breaks at all (minified JSON, a log on one line) is
// read to its end by the same offsets as any other, and costs no more.

/** The longest line; a longer one is split into lines of this length. */
export const MAX_LINE_CHARS = 2000;

/** A window being read. */
export interface Window {
  /** The first line wanted, from 1. */
  readonly offset: number;
  /** How many lines are wanted. */
  readonly limit: number;
  /** How many characters of lines are kept. */
  readonly maxChars: number;
  /** The lines kept. */
  readonly lines: Array<string>;
  /** The line being read: its number, its length so far, the text kept of it and whether it has any. */
  line: number;
  length: number;
  partial: string;
  open: boolean;
  /** The characters kept in `lines`. */
  chars: number;
  /** Whether the window is full and the file goes on: the rest need not be read. */
  more: boolean;
}

export const window = (offset: number, limit: number, maxChars: number): Window => ({
  offset,
  limit,
  maxChars,
  lines: [],
  line: 1,
  length: 0,
  partial: "",
  open: false,
  chars: 0,
  more: false,
});

const end = (state: Window): void => {
  const text = state.partial.replace(/\r$/u, "");
  if (state.line >= state.offset) {
    if (state.lines.length >= state.limit || state.chars + text.length > state.maxChars) {
      state.more = true;
    } else {
      state.lines.push(text);
      state.chars += text.length;
    }
  }
  state.line++;
  state.length = 0;
  state.partial = "";
  state.open = false;
};

/** Whether the code unit at `index` is the first half of a character written as two. */
const opensPair = (text: string, index: number): boolean => {
  const unit = text.charCodeAt(index);
  return unit >= 0xd800 && unit <= 0xdbff;
};

const grow = (state: Window, text: string): void => {
  let from = 0;
  while (from < text.length && !state.more) {
    let take = Math.min(MAX_LINE_CHARS - state.length, text.length - from);
    // A line is not split inside a character.
    if (take < text.length - from && opensPair(text, from + take - 1)) take--;
    if (take <= 0) {
      end(state);
      continue;
    }
    // A line before the window is counted, not kept.
    if (state.line >= state.offset) state.partial += text.slice(from, from + take);
    state.length += take;
    state.open = true;
    from += take;
  }
};

/** Reads the next text of the file into the window. */
export const scan = (state: Window, text: string): void => {
  let from = 0;
  while (!state.more) {
    const breakAt = text.indexOf("\n", from);
    if (breakAt < 0) break;
    grow(state, text.slice(from, breakAt));
    if (!state.more) end(state);
    from = breakAt + 1;
  }
  if (!state.more) grow(state, text.slice(from));
};

/** Ends the file: its last line counts when it has text, with or without a line break after it. */
export const finish = (state: Window): void => {
  if (!state.more && state.open) end(state);
};
