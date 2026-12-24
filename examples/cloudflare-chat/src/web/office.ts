/**
 * What the sandbox adds to a session, over HTTP: the files people upload and the agent leaves, and the invoices the
 * agent issued. An engine without sandboxes (`examples/rivet-chat`) serves neither, and the page hides them.
 */
import { useCallback, useEffect, useState } from "react";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { type FileInfo, Files, type Invoice, Invoices, MAX_FILE_BYTES } from "../protocol.ts";

const base = (sessionId: string) => `/api/sessions/${sessionId}`;

export const fileUrl = (sessionId: string, name: string): string =>
  `${base(sessionId)}/files/${encodeURIComponent(name)}`;

const Failure = Schema.Struct({ error: Schema.String });

/** Uploads a file under its own name, replacing an earlier one; throws what went wrong. */
export const upload = async (sessionId: string, file: File): Promise<void> => {
  if (file.size > MAX_FILE_BYTES) {
    throw new Error(`${file.name} is over ${MAX_FILE_BYTES / 1024 / 1024} MB`);
  }
  const response = await fetch(fileUrl(sessionId, file.name), { method: "PUT", body: file });
  if (response.ok) return;
  const reason = Schema.decodeUnknownOption(Schema.fromJsonString(Failure))(await response.text());
  throw new Error(
    Option.match(reason, {
      onNone: () => `Could not upload ${file.name}`,
      onSome: ({ error }) => error,
    }),
  );
};

export interface Office {
  /** Whether this session has a sandbox. */
  readonly available: boolean;
  readonly files: ReadonlyArray<FileInfo>;
  readonly invoices: ReadonlyArray<Invoice>;
  readonly refresh: () => void;
}

/**
 * The session's files and invoices, read again whenever `changes` does. Files are read only once `used`: listing them
 * starts the container.
 */
export const useOffice = (sessionId: string, used: boolean, changes: string): Office => {
  const [available, setAvailable] = useState(false);
  const [files, setFiles] = useState<ReadonlyArray<FileInfo>>([]);
  const [invoices, setInvoices] = useState<ReadonlyArray<Invoice>>([]);
  const [reads, setReads] = useState(0);
  const refresh = useCallback(() => setReads((count) => count + 1), []);
  useEffect(() => {
    let current = true;
    const read = async () => {
      const issued = await fetch(`${base(sessionId)}/invoices`);
      if (!current || !issued.ok) return;
      setInvoices(Schema.decodeUnknownSync(Invoices)(await issued.json()));
      setAvailable(true);
      if (!used && reads === 0) return;
      const listed = await fetch(`${base(sessionId)}/files`);
      if (current && listed.ok) setFiles(Schema.decodeUnknownSync(Files)(await listed.json()));
    };
    // A failed read leaves what the page shows; the next change reads again.
    read().catch(() => undefined);
    return () => {
      current = false;
    };
  }, [sessionId, used, changes, reads]);
  return { available, files, invoices, refresh };
};
