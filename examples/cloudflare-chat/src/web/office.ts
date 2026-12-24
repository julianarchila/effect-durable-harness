/**
 * What the sandbox adds to a session: the files people attach and the agent sends, and the invoices the agent
 * issued. An engine without sandboxes (`examples/rivet-chat`) serves neither, and the page hides them.
 *
 * A file is uploaded before its prompt is sent (`FileClient.upload` to the API Worker, which stores it in R2), and
 * the prompt names it by ID. The files a conversation shows are read from its entries: nothing lists a directory.
 */
import { useEffect, useState } from "react";
import type * as ConversationState from "@effect-durable-harness/host/ConversationState";
import { FileRef } from "@effect-durable-harness/core/Message";
import * as FileClient from "@effect-durable-harness/files/FileClient";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { type Invoice, Invoices, MAX_FILE_BYTES } from "../protocol.ts";

const base = (sessionId: string) => `/api/sessions/${sessionId}`;

export const fileUrl = (sessionId: string, file: FileRef): string =>
  `${base(sessionId)}/files/${encodeURIComponent(file.id)}`;

/** Stores a file of the session and answers its reference; rejects with what went wrong. */
export const upload = (sessionId: string, file: File): Promise<FileRef> => {
  if (file.size > MAX_FILE_BYTES) {
    return Promise.reject(new Error(`${file.name} is over ${MAX_FILE_BYTES / 1024 / 1024} MB`));
  }
  return Effect.runPromise(FileClient.upload(`${base(sessionId)}/files`, file));
};

/** What `send_file` records: the files it delivered (`Files.SendFileDetails`, without bundling the tools). */
const Sent = Schema.Struct({ files: Schema.Array(FileRef) });

/** A file of the conversation, and who brought it. */
export interface ConversationFile {
  readonly file: FileRef;
  readonly from: "user" | "agent";
}

/** The files `send_file` delivered in an entry, or none for any other entry. */
export const sentFiles = (entry: ConversationState.EntryView): ReadonlyArray<FileRef> =>
  entry.toolResult?.name !== "send_file" || entry.toolResult.isError
    ? []
    : Option.match(Schema.decodeUnknownOption(Sent)(entry.toolResult.details), {
        onNone: () => [],
        onSome: (sent) => sent.files,
      });

/** The files people attached and the agent sent, each once, newest last. */
export const conversationFiles = (
  entries: ReadonlyArray<ConversationState.EntryView>,
): ReadonlyArray<ConversationFile> => {
  const files = new Map<string, ConversationFile>();
  for (const entry of entries) {
    if (entry.role === "user") {
      for (const file of entry.files) files.set(file.id, { file, from: "user" });
    }
    for (const file of sentFiles(entry)) files.set(file.id, { file, from: "agent" });
  }
  return [...files.values()];
};

export interface Office {
  /** Whether this session has a sandbox. */
  readonly available: boolean;
  readonly invoices: ReadonlyArray<Invoice>;
}

/** The session's invoices, read again whenever `changes` does. */
export const useOffice = (sessionId: string, changes: string): Office => {
  const [available, setAvailable] = useState(false);
  const [invoices, setInvoices] = useState<ReadonlyArray<Invoice>>([]);
  useEffect(() => {
    let current = true;
    const read = async () => {
      const issued = await fetch(`${base(sessionId)}/invoices`);
      if (!current || !issued.ok) return;
      setInvoices(Schema.decodeUnknownSync(Invoices)(await issued.json()));
      setAvailable(true);
    };
    // A failed read leaves what the page shows; the next change reads again.
    read().catch(() => undefined);
    return () => {
      current = false;
    };
  }, [sessionId, changes]);
  return { available, invoices };
};
