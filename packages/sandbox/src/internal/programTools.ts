/**
 * The tools a program reaches, fixed for an agent: their signatures as text for the model, and the client that
 * calls them, installed in the sandbox as a Python module (`harness_tools`) and a command (`call-tool`). The
 * client is the same for every agent: the harness validates the arguments.
 */
import type * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Schema from "effect/Schema";
import { signatureOf } from "./signatures.ts";

export interface ProgramTools {
  readonly names: ReadonlySet<string>;
  /** Each tool's signature, by name. */
  readonly signatures: Readonly<Record<string, string>>;
}

/** Checks and fixes the list. Dies on a duplicate name or a tool programs cannot call: broken setup. */
export const tools = (list: ReadonlyArray<AgentTool.Any>): ProgramTools => {
  const signatures = new Map<string, string>();
  for (const tool of list) {
    if (signatures.has(tool.name)) throw new TypeError(`Program tool ${tool.name} is listed twice`);
    if (tool.definition.callers !== undefined && !tool.definition.callers.includes("tools")) {
      throw new TypeError(`Program tool ${tool.name} cannot be called by tools`);
    }
    // SAFETY: tools are built by `AgentTool.make`, whose definition keeps `structuredOutput` when given.
    const { structuredOutput } = tool.definition as {
      readonly structuredOutput?: Schema.Top | undefined;
    };
    signatures.set(
      tool.name,
      signatureOf({
        name: tool.name,
        description: tool.definition.description,
        args: tool.definition.jsonSchema ?? documentOf(tool.definition.parameters),
        returns: structuredOutput === undefined ? undefined : documentOf(structuredOutput),
      }),
    );
  }
  return { names: new Set(signatures.keys()), signatures: Object.fromEntries(signatures) };
};

const documentOf = (schema: Schema.Top): Schema.JsonObject => {
  const document = Schema.toJsonSchemaDocument(schema);
  // SAFETY: a generated JSON Schema document is JSON.
  return { ...document.schema, $defs: document.definitions } as Schema.JsonObject;
};

/** Where the client lives in the sandbox. */
export const SDK_DIR = "/tmp/harness/sdk";

/** The client's files, with the signatures of `tools`: written before each run, idempotently. */
export const sdkFiles = (
  tools: ProgramTools,
): ReadonlyArray<{
  readonly path: string;
  readonly content: string;
  readonly executable?: boolean;
}> => [
  { path: `${SDK_DIR}/signatures.json`, content: JSON.stringify(tools.signatures) },
  { path: `${SDK_DIR}/harness_tools.py`, content: PYTHON_CLIENT },
  { path: `${SDK_DIR}/call-tool`, content: CALL_TOOL, executable: true },
];

const CALL_TOOL = String.raw`#!/usr/bin/env python3
"""call-tool <tool> '<json args>': prints the tool's value as JSON; on failure prints the error, exits 1.
call-tool --list: the tools, their arguments and what they return."""
import json, sys
from harness_tools import ToolError, call, signatures

if len(sys.argv) < 2:
    sys.exit(__doc__)
if sys.argv[1] == "--list":
    print("\n".join(signatures().values()))
    sys.exit()
try:
    args = json.loads(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2] else {}
except ValueError as e:
    sys.exit(f"The arguments are not JSON: {e}")
try:
    print(json.dumps(call(sys.argv[1], args)))
except ToolError as e:
    sys.exit(str(e))
`;

const PYTHON_CLIENT = String.raw`"""Calls the harness's tools from a program in the sandbox: tools.get_readings(sensor="t1").

Each call is a keyed nested call of the tool call that started this program: it runs once, and a retry
gets the same answer.
"""
import fcntl, http.client, json, os, time, urllib.error, urllib.request

_BRIDGE = os.environ["HARNESS_BRIDGE"]
_TOKEN = os.environ["HARNESS_TOKEN"]
_SEQ = os.path.join(os.environ.get("HARNESS_RUN_DIR", "/tmp"), "seq")


class ToolError(Exception):
    pass


def signatures():
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "signatures.json")) as f:
        return json.load(f)


def _next_seq():
    # One counter per run, shared by every process of the run.
    with open(_SEQ + ".lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            n = int(open(_SEQ).read() or 0) + 1
        except FileNotFoundError:
            n = 1
        with open(_SEQ, "w") as f:
            f.write(str(n))
        return n


def _refusal(error, tool):
    # Only the bridge's own error is an answer. Anything else (a reset that cut the call, a deploy in progress)
    # never got one, and the call's key makes a retry safe.
    try:
        body = json.loads(error.read())
        if error.code != 504 and body["_tag"].startswith("Bridge"):
            return body["message"] + _hint(tool, body["_tag"])
    except (ValueError, KeyError, TypeError, AttributeError, OSError, http.client.HTTPException):
        pass
    # The API could not read the request: the same one fails again.
    return "Invalid arguments: a JSON object is required" if error.code == 400 else None


def _hint(tool, tag):
    known = signatures()
    if tool not in known:
        return f"\nThe tools are: {', '.join(known)}"
    return f"\nSignature: {known[tool]}" if tag == "BridgeInvalid" else ""


def call(tool, args):
    if not isinstance(args, dict):
        raise ToolError(f"{tool}: name the arguments.{_hint(tool, 'BridgeInvalid')}")
    body = json.dumps({"_tag": "Call", "tool": tool, "args": args}).encode()
    seq = _next_seq()
    for attempt in range(8):
        req = urllib.request.Request(
            f"{_BRIDGE}/c{seq}",
            data=body,
            headers={"authorization": f"Bearer {_TOKEN}", "content-type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=330) as res:
                return json.loads(res.read())["ok"]
        except urllib.error.HTTPError as e:
            message = _refusal(e, tool)
            if message is not None:
                raise ToolError(message) from None
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(min(2 ** attempt, 30))
    raise ToolError(f"{tool}: the harness did not answer")


class _Tools:
    def __getitem__(self, name):
        def run(*args, **named):
            if len(args) == 1 and isinstance(args[0], dict):
                return call(name, {**args[0], **named})
            return call(name, args if args else named)
        return run

    def __getattr__(self, name):
        # Python's own probes (copy, inspect) are not tools.
        if name.startswith("__"):
            raise AttributeError(name)
        return self[name]

    def __dir__(self):
        return list(signatures())


tools = _Tools()
`;
