/**
 * One session: the conversations on the left, the watched conversation in the middle, and the session's live
 * tasks on the right. Everything shown comes from the session socket, through `SessionClient`, which reconnects,
 * resends unanswered commands and re-watches the conversation on its own; the page holds only what is typed and
 * which conversation is watched.
 */
import { useEffect, useRef, useState, type KeyboardEvent } from "react";
import type * as ConversationState from "@effect-durable-harness/host/ConversationState";
import type * as ConversationTranscript from "@effect-durable-harness/core/ConversationTranscript";
import {
  type ConversationSnapshot,
  useConversation,
  useSession,
} from "@effect-durable-harness/host/react";
import * as SessionClient from "@effect-durable-harness/host/SessionClient";
import {
  type ActivityTask,
  type ConversationSummary,
  MAX_CONTENT_CHARACTERS,
  type WhenBusy,
} from "@effect-durable-harness/host/SessionProtocol";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type { FileRef } from "@effect-durable-harness/core/Message";
import { ROOT_CONVERSATION_ID } from "../protocol.ts";
import { commandOf, inputOf, subagentOf, typingNames } from "./chat.ts";
import { Markdown } from "./Markdown.tsx";
import {
  type ConversationFile,
  type Office,
  conversationFiles,
  fileUrl,
  sentFiles,
  upload,
  useOffice,
} from "./office.ts";

const TYPING_IDLE_MS = 3_000;
const showJson = Schema.encodeSync(Schema.fromJsonString(Schema.Json));

// Under `alchemy dev` on Bun, the Vite server's WebSocket proxy drops the upgrade (Bun's `node:http` client reports
// the 101 as a plain response), so in development the socket goes straight to the API Worker. Deployed, it goes
// through the front door like every other request.
const socketBase = (): string =>
  import.meta.env.DEV && import.meta.env["VITE_API_URL"] !== undefined
    ? String(import.meta.env["VITE_API_URL"])
    : window.location.href;

interface SessionPageProps {
  readonly sessionId: string;
  readonly username: string;
  readonly onRename: () => void;
}

export const SessionPage = ({ sessionId, username, onRename }: SessionPageProps) => {
  // The socket opens in an effect, so StrictMode's second mount gets a client of its own.
  const [client, setClient] = useState<SessionClient.SessionClient>();
  useEffect(() => {
    const connected = SessionClient.make({
      url: new URL(`/api/sessions/${sessionId}`, socketBase()).toString(),
      params: [["username", username]],
    });
    setClient(connected);
    return () => connected.close();
  }, [sessionId, username]);
  return client === undefined ? null : (
    <Session client={client} sessionId={sessionId} username={username} onRename={onRename} />
  );
};

interface SessionProps extends SessionPageProps {
  readonly client: SessionClient.SessionClient;
}

/** What the page does: commands, the conversation they open, and the last command's error. */
interface Actions {
  readonly open: (conversationId: number) => void;
  readonly create: () => void;
  readonly fork: (entryId: number) => void;
  /** Sends a prompt with the files it names, each uploaded before. */
  readonly submit: (content: string, files: ReadonlyArray<FileRef>, whenBusy: WhenBusy) => void;
  readonly typing: (on: boolean) => void;
  /** Pages older history in: the view holds only a window of the newest entries. */
  readonly loadEarlier: () => void;
  readonly fillGap: (gap: ConversationTranscript.TranscriptGap) => void;
}

const Session = ({ client, sessionId, username, onRename }: SessionProps) => {
  const session = useSession(client);
  const [watched, setWatched] = useState(ROOT_CONVERSATION_ID);
  const [error, setError] = useState<string>();
  const conversation = useConversation(client, watched);
  // Every command's Effect is run: it sends the command (resent after a reconnect) and waits for the answer.
  const run = <A,>(command: Effect.Effect<A, SessionClient.CommandFailed>, then?: (a: A) => void) =>
    Effect.runFork(
      command.pipe(
        Effect.match({
          onFailure: (failure) => setError(failure.message),
          onSuccess: (value) => {
            setError(undefined);
            then?.(value);
          },
        }),
      ),
    );
  const entries = conversation.status === "ready" ? conversation.entries : [];
  const results = entries.filter((entry) => entry.role === "tool").length;
  const office = useOffice(sessionId, `${results} ${conversation.running}`);
  const actions: Actions = {
    open: setWatched,
    create: () => run(client.create(), setWatched),
    fork: (entryId) => run(client.fork(watched, entryId), setWatched),
    submit: (content, files, whenBusy) => run(client.submit(watched, content, { whenBusy, files })),
    typing: (on) => client.presence(watched, on ? { typing: true } : null),
    loadEarlier: () => run(client.loadEarlier(watched)),
    fillGap: (gap) => run(client.fillGap(watched, gap)),
  };
  return (
    <div className="session">
      <header className="topbar">
        <span className="brand">durable chat</span>
        <span className="session-id" title="Share this page's link to invite others">
          {sessionId}
        </span>
        <CopyLink />
        <span className={`status status-${session.status}`}>{session.status}</span>
        <span className="spacer" />
        {conversation.status === "ready" ? <Usage conversation={conversation} /> : null}
        <button type="button" className="link" onClick={onRename}>
          {username}
        </button>
      </header>
      <Sidebar
        conversations={session.conversations}
        watched={watched}
        onOpen={actions.open}
        onCreate={actions.create}
      />
      <section className="conversation" aria-label={`Conversation ${watched}`}>
        <Transcript
          watched={watched}
          conversation={conversation}
          actions={actions}
          files={office.available}
          sessionId={sessionId}
        />
        <Composer
          key={watched}
          actions={actions}
          typing={typingNames(conversation.peers)}
          error={error}
          busy={conversation.running}
          sessionId={sessionId}
          office={office}
        />
      </section>
      <aside className="side">
        <Activity tasks={session.activity} onOpen={actions.open} />
        {office.available ? (
          <OfficePanels sessionId={sessionId} office={office} files={conversationFiles(entries)} />
        ) : null}
      </aside>
    </div>
  );
};

const CopyLink = () => {
  const [copied, setCopied] = useState(false);
  return (
    <button
      type="button"
      className="link"
      onClick={() => {
        void navigator.clipboard.writeText(window.location.href).then(() => {
          setCopied(true);
          setTimeout(() => setCopied(false), 1500);
        });
      }}
    >
      {copied ? "Copied" : "Copy link"}
    </button>
  );
};

const money = new Intl.NumberFormat("en", {
  style: "currency",
  currency: "USD",
  maximumFractionDigits: 4,
});
const count = new Intl.NumberFormat("en");

interface UsageProps {
  readonly conversation: ConversationSnapshot;
}

const Usage = ({ conversation }: UsageProps) => (
  <span className="usage">
    <span>{conversation.model ?? "no model"}</span>
    <span>{count.format(conversation.tokens)} tokens</span>
    <span>{money.format(conversation.cost)}</span>
  </span>
);

const labelOf = (conversation: ConversationSummary): string => {
  if (conversation.id === ROOT_CONVERSATION_ID) return "Main";
  if (conversation.owner !== undefined) return `Subagent of #${conversation.owner.conversationId}`;
  if (conversation.parent !== undefined) return `Fork of #${conversation.parent.conversationId}`;
  return "Conversation";
};

interface SidebarProps {
  readonly conversations: ReadonlyArray<ConversationSummary>;
  readonly watched: number;
  readonly onOpen: (conversationId: number) => void;
  readonly onCreate: () => void;
}

const Sidebar = ({ conversations, watched, onOpen, onCreate }: SidebarProps) => (
  <nav className="sidebar" aria-label="Conversations">
    <button type="button" className="primary" onClick={onCreate}>
      New conversation
    </button>
    <ul>
      {conversations.map((conversation) => (
        <li key={conversation.id}>
          <button
            type="button"
            className={conversation.id === watched ? "item selected" : "item"}
            aria-current={conversation.id === watched ? "page" : undefined}
            onClick={() => onOpen(conversation.id)}
          >
            <span className="item-id">#{conversation.id}</span>
            <span>{labelOf(conversation)}</span>
          </button>
        </li>
      ))}
    </ul>
  </nav>
);

const time = new Intl.DateTimeFormat("en", { hour: "2-digit", minute: "2-digit" });

interface TranscriptProps {
  readonly watched: number;
  readonly conversation: ConversationSnapshot;
  readonly actions: Actions;
  /** Whether the agent works on attached files. */
  readonly files: boolean;
  readonly sessionId: string;
}

const Transcript = ({ watched, conversation, actions, files, sessionId }: TranscriptProps) => {
  const end = useRef<HTMLDivElement>(null);
  // Follows the newest entry, not the count: loading earlier history keeps the reader where they are.
  const newest = conversation.entries.at(-1)?.id;
  const partial = conversation.live?.text.length ?? 0;
  useEffect(() => {
    end.current?.scrollIntoView({ block: "end" });
  }, [newest, partial, watched]);
  if (conversation.status === "missing") {
    return <div className="transcript empty">Conversation #{watched} does not exist.</div>;
  }
  if (conversation.status === "loading") {
    return <div className="transcript empty">Loading conversation #{watched}…</div>;
  }
  return (
    <div className="transcript" aria-live="polite">
      {conversation.entries.length === 0 && conversation.live === undefined ? (
        <p className="empty">
          {files
            ? "Nothing here yet. Attach a spreadsheet and say what to do with it, or just ask."
            : "Nothing here yet. Ask about the weather, roll dice, schedule a reminder, or search past conversations."}
        </p>
      ) : null}
      {conversation.items.map((item) => {
        if (item.kind === "earlier") {
          return (
            <button key="earlier" type="button" className="page" onClick={actions.loadEarlier}>
              Load earlier messages
            </button>
          );
        }
        if (item.kind === "gap") {
          return (
            <button
              key={`gap-${item.after}`}
              type="button"
              className="page"
              onClick={() => actions.fillGap(item)}
            >
              Load missing messages
            </button>
          );
        }
        return (
          <Entry
            key={item.entry.id}
            sessionId={sessionId}
            entry={item.entry}
            onFork={() => actions.fork(item.entry.id)}
            onOpen={actions.open}
          />
        );
      })}
      {conversation.tools.length === 0 ? null : (
        <div className="tools">
          {conversation.tools.map((tool) => (
            <ToolSlot key={tool.callId} tool={tool} onOpen={actions.open} />
          ))}
        </div>
      )}
      {conversation.live === undefined ? null : (
        <article className="message assistant streaming">
          <div className="meta">assistant</div>
          <div className="text">
            {conversation.live.text}
            <span className="cursor" aria-hidden="true" />
          </div>
          {conversation.live.retry === undefined ? null : (
            <div className="notice">Retrying: {conversation.live.retry}</div>
          )}
        </article>
      )}
      {conversation.queued.map((item) => (
        <article key={`queued-${item.id}`} className="message user queued">
          <div className="meta">
            {item.steer ? "steering: read at the next step" : "queued for the next turn"}
          </div>
          <div className="text">{inputOf(item.text).text}</div>
          <Attached sessionId={sessionId} files={item.files} />
        </article>
      ))}
      {conversation.sending.map((item) => (
        <article key={item.requestId} className="message user queued">
          <div className="meta">sending</div>
          <div className="text">{inputOf(item.content).text}</div>
        </article>
      ))}
      <div ref={end} />
    </div>
  );
};

interface EntryProps {
  readonly sessionId: string;
  readonly entry: ConversationState.EntryView;
  readonly onFork: () => void;
  readonly onOpen: (conversationId: number) => void;
}

const Entry = ({ sessionId, entry, onFork, onOpen }: EntryProps) => {
  const at = entry.at === undefined ? undefined : time.format(entry.at);
  switch (entry.role) {
    case "user": {
      const input = inputOf(entry.text);
      return input.kind === "scheduled" ? (
        <article className="message scheduled">
          <div className="meta">
            <span>Scheduled instruction</span>
            {at === undefined ? null : <time>{at}</time>}
          </div>
          <div className="text">{input.text}</div>
        </article>
      ) : (
        <article className="message user">
          <div className="meta">
            <span>{input.username ?? "user"}</span>
            {at === undefined ? null : <time>{at}</time>}
            <button type="button" className="link fork" onClick={onFork}>
              Fork from here
            </button>
          </div>
          <div className="text">{input.text}</div>
          <Attached sessionId={sessionId} files={entry.files} />
        </article>
      );
    }
    case "assistant":
      return (
        <article className="message assistant">
          <div className="meta">
            <span>assistant</span>
            {at === undefined ? null : <time>{at}</time>}
          </div>
          {entry.text === "" ? null : <Markdown text={entry.text} />}
          {entry.toolCalls.map((call) => (
            <ToolCall key={call.callId} name={call.name} args={call.args} />
          ))}
          {entry.stopped === undefined ? null : (
            <div className="notice">Stopped: {entry.stopped}</div>
          )}
        </article>
      );
    case "tool": {
      const result = entry.toolResult;
      const child = subagentOf(result?.details);
      return (
        <article className={result?.isError === true ? "result error" : "result"}>
          <div className="meta">
            <code>{result?.name}</code>
            {result?.isError === true ? <span>failed</span> : null}
            {child === undefined ? null : (
              <button type="button" className="link" onClick={() => onOpen(child)}>
                Open subagent #{child}
              </button>
            )}
          </div>
          <pre>{entry.text}</pre>
          {/* What the agent gave the person (`send_file`), and what it looked at (`read_file`). */}
          <Attached sessionId={sessionId} files={[...sentFiles(entry), ...entry.files]} />
        </article>
      );
    }
    case "data":
      return null;
  }
};

interface AttachedProps {
  readonly sessionId: string;
  readonly files: ReadonlyArray<FileRef>;
}

/** The files of a message, each a link that downloads it (an image or a PDF opens in place). */
const Attached = ({ sessionId, files }: AttachedProps) =>
  files.length === 0 ? null : (
    <div className="attached">
      {files.map((file) => (
        <a
          key={file.id}
          className="chip"
          href={fileUrl(sessionId, file)}
          target="_blank"
          rel="noreferrer"
          title={`${file.mediaType}, ${bytes(file.size)}`}
        >
          {file.name}
        </a>
      ))}
    </div>
  );

const ToolCall = ({ name, args }: { readonly name: string; readonly args: Schema.Json }) => {
  const command = commandOf(name, args);
  return command === undefined ? (
    <div className="call">
      <code>{name}</code> <code className="args">{showJson(args)}</code>
    </div>
  ) : (
    <div className="call">
      <code>{name}</code>
      <pre className="command">{command}</pre>
    </div>
  );
};

interface ToolSlotProps {
  readonly tool: ConversationState.LiveToolView;
  readonly onOpen: (conversationId: number) => void;
}

const ToolSlot = ({ tool, onOpen }: ToolSlotProps) => {
  const child = subagentOf(tool.details);
  return (
    <div className={`slot slot-${tool.status}`}>
      <code>{tool.name}</code>
      <span className="slot-status">{tool.status}</span>
      {child === undefined ? null : (
        <button type="button" className="link" onClick={() => onOpen(child)}>
          Watch subagent #{child}
        </button>
      )}
      {tool.output === undefined ? null : <pre>{tool.output}</pre>}
    </div>
  );
};

/** The files of the message being written, uploaded as they are picked. */
const useAttachments = (sessionId: string) => {
  const [files, setFiles] = useState<ReadonlyArray<FileRef>>([]);
  const [pending, setPending] = useState(0);
  const [failure, setFailure] = useState<string>();
  const attach = (picked: ReadonlyArray<File>) => {
    setFailure(undefined);
    for (const file of picked) {
      setPending((count) => count + 1);
      upload(sessionId, file)
        .then((stored) => setFiles((attached) => [...attached, stored]))
        .catch((cause: unknown) =>
          setFailure(cause instanceof Error ? cause.message : `Could not upload ${file.name}`),
        )
        .finally(() => setPending((count) => count - 1));
    }
  };
  return {
    files,
    uploading: pending > 0,
    failure,
    attach,
    remove: (id: string) => setFiles((attached) => attached.filter((one) => one.id !== id)),
    clear: () => {
      setFiles([]);
      setFailure(undefined);
    },
  };
};

interface ComposerProps {
  readonly actions: Actions;
  readonly typing: ReadonlyArray<string>;
  readonly error: string | undefined;
  /** The agent is working: a message can steer the run or follow it up. */
  readonly busy: boolean;
  readonly sessionId: string;
  readonly office: Office;
}

const Composer = ({ actions, typing, error, busy, sessionId, office }: ComposerProps) => {
  const { files, uploading, failure, attach, remove, clear } = useAttachments(sessionId);
  const picker = useRef<HTMLInputElement>(null);
  const [draft, setDraft] = useState("");
  /** Set when the message was sent before its files were up: it goes once they are. */
  const [waiting, setWaiting] = useState<WhenBusy>();
  const idle = useRef<ReturnType<typeof setTimeout>>(undefined);
  const active = useRef(false);
  // The latest actions, for the unmount cleanup: they are a new object on every render.
  const latest = useRef(actions);
  latest.current = actions;
  const setTyping = (on: boolean) => {
    clearTimeout(idle.current);
    if (on) idle.current = setTimeout(() => setTyping(false), TYPING_IDLE_MS);
    if (active.current === on) return;
    active.current = on;
    actions.typing(on);
  };
  useEffect(
    () => () => {
      clearTimeout(idle.current);
      if (active.current) latest.current.typing(false);
    },
    [],
  );
  const send = (whenBusy: WhenBusy) => {
    const content = draft.trim();
    if (uploading) {
      setWaiting(whenBusy);
      return;
    }
    // Files alone are a message too.
    if (content === "" && files.length === 0) return;
    actions.submit(content, files, whenBusy);
    setDraft("");
    clear();
    setTyping(false);
  };
  useEffect(() => {
    if (uploading || waiting === undefined) return;
    setWaiting(undefined);
    // A failed upload keeps the message: it would arrive without its file.
    if (failure === undefined) send(waiting);
  }, [uploading, waiting, failure]);
  const empty = draft.trim() === "" && files.length === 0 && !uploading;
  const onKeyDown = (event: KeyboardEvent<HTMLTextAreaElement>) => {
    if (event.key === "Enter" && !event.shiftKey && !event.nativeEvent.isComposing) {
      event.preventDefault();
      send(event.metaKey || event.ctrlKey ? "steer" : "followUp");
    }
  };
  return (
    <form
      className="composer"
      onDragOver={(event) => {
        if (office.available) event.preventDefault();
      }}
      onDrop={(event) => {
        if (!office.available) return;
        event.preventDefault();
        attach([...event.dataTransfer.files]);
      }}
      onSubmit={(event) => {
        event.preventDefault();
        send("followUp");
      }}
    >
      <div className="presence" aria-live="polite">
        {typing.length === 0
          ? null
          : `${typing.join(", ")} ${typing.length === 1 ? "is" : "are"} typing…`}
        {error === undefined ? null : <span className="error">{error}</span>}
        {failure === undefined ? null : <span className="error">{failure}</span>}
      </div>
      {files.length === 0 && !uploading ? null : (
        <div className="attached">
          {files.map((file) => (
            <button
              key={file.id}
              type="button"
              className="chip"
              title={`Detach ${file.name}`}
              aria-label={`Detach ${file.name}`}
              onClick={() => remove(file.id)}
            >
              {file.name} ×
            </button>
          ))}
          {uploading ? (
            <span className="chip">
              {waiting === undefined ? "Uploading…" : "Uploading, then sending…"}
            </span>
          ) : null}
        </div>
      )}
      <div className="composer-row">
        {office.available ? (
          <>
            <input
              ref={picker}
              type="file"
              multiple
              hidden
              onChange={(event) => {
                attach([...(event.target.files ?? [])]);
                // The same file can be picked again.
                event.target.value = "";
              }}
            />
            <button type="button" className="secondary" onClick={() => picker.current?.click()}>
              Attach
            </button>
          </>
        ) : null}
        <textarea
          aria-label="Message"
          rows={2}
          value={draft}
          maxLength={MAX_CONTENT_CHARACTERS}
          placeholder={
            busy
              ? "The agent is working. Enter queues for the next turn, Ctrl+Enter steers this one."
              : "Message the agent. Enter sends, Shift+Enter adds a line."
          }
          onChange={(event) => {
            setDraft(event.target.value);
            setTyping(event.target.value !== "");
          }}
          onKeyDown={onKeyDown}
        />
        {busy ? (
          <button
            type="button"
            className="secondary"
            disabled={empty}
            title="Join the run in progress: the agent reads it before its next step"
            onClick={() => send("steer")}
          >
            Steer
          </button>
        ) : null}
        <button type="submit" className="primary" disabled={empty || waiting !== undefined}>
          {busy ? "Queue" : "Send"}
        </button>
      </div>
    </form>
  );
};

interface ActivityProps {
  readonly tasks: ReadonlyArray<ActivityTask>;
  readonly onOpen: (conversationId: number) => void;
}

const Activity = ({ tasks, onOpen }: ActivityProps) => (
  <section className="activity" aria-label="Activity">
    <h2>Activity</h2>
    {tasks.length === 0 ? <p className="empty">No tasks running.</p> : null}
    <ul>
      {tasks.map((task) => (
        <li key={task.id} className={task.abortRequested ? "task aborting" : "task"}>
          <div className="task-head">
            <code>{task.kind}</code>
            <span className="task-status">{task.status}</span>
          </div>
          <div className="task-meta">
            <span>#{task.id}</span>
            <button type="button" className="link" onClick={() => onOpen(task.conversationId)}>
              conversation #{task.conversationId}
            </button>
            {task.phase === undefined ? null : <span>phase {task.phase}</span>}
            {task.owner === undefined ? null : <span>owned by #{task.owner}</span>}
            {task.background ? <span>background</span> : null}
            {task.waitingOn === undefined || task.waitingOn.length === 0 ? null : (
              <span>waiting on {task.waitingOn.map((id) => `#${id}`).join(", ")}</span>
            )}
          </div>
        </li>
      ))}
    </ul>
  </section>
);

interface OfficePanelsProps {
  readonly sessionId: string;
  readonly office: Office;
  /** The files of the watched conversation: what people attached and what the agent sent. */
  readonly files: ReadonlyArray<ConversationFile>;
}

const OfficePanels = ({ sessionId, office, files }: OfficePanelsProps) => (
  <>
    <section className="activity" aria-label="Files">
      <h2>Files</h2>
      {files.length === 0 ? <p className="empty">Attach a file to a message.</p> : null}
      <ul>
        {files.map(({ file, from }) => (
          <li key={file.id} className="file">
            <a href={fileUrl(sessionId, file)} download={file.name}>
              {file.name}
            </a>
            <span className="file-size">
              {from === "agent" ? "from the agent, " : ""}
              {bytes(file.size)}
            </span>
          </li>
        ))}
      </ul>
    </section>
    <section className="activity" aria-label="Invoices">
      <h2>Invoices</h2>
      {office.invoices.length === 0 ? <p className="empty">None issued.</p> : null}
      <ul>
        {office.invoices.map((invoice) => (
          <li key={invoice.id} className="task">
            <div className="task-head">
              <code>{invoice.id}</code>
              <span>{dollars.format(invoice.amount_usd)}</span>
            </div>
            <div className="task-meta">
              <span>{invoice.customer_id}</span>
              <span>{invoice.concept}</span>
            </div>
          </li>
        ))}
      </ul>
    </section>
  </>
);

const dollars = new Intl.NumberFormat("en", { style: "currency", currency: "USD" });

const bytes = (size: number) =>
  size < 1024
    ? `${size} B`
    : size < 1024 ** 2
      ? `${Math.round(size / 1024)} KB`
      : `${(size / 1024 ** 2).toFixed(1)} MB`;
