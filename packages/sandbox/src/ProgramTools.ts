/**
 * The tools a program reaches, fixed for an agent: one list, described to the model and installed in the sandbox
 * as a command (`call-tool`) and a Python module (`harness_tools`).
 */
import type * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Schema from "effect/Schema";
import * as PythonSdk from "./PythonSdk.ts";

export interface ProgramTools {
  /** The tools, to register with `callers: ["tools"]` so only programs reach them, or with the model too. */
  readonly only: ReadonlyArray<AgentTool.Any>;
  readonly names: ReadonlySet<string>;
  /** For the model: each tool with its arguments and what it returns, as JSON Schema. */
  readonly describe: string;
  /** The same tools as typed Python: signatures for the model, and the module for the sandbox. */
  readonly typed: PythonSdk.PythonSdk;
}

/** Which SDK the sandbox gets: `tools.<name>(**args)` resolved at run time, or generated typed functions. */
export type SdkStyle = "generic" | "typed";

/** Checks and fixes the list. Dies on a duplicate name or a tool programs cannot call: broken setup. */
export const tools = (list: ReadonlyArray<AgentTool.Any>): ProgramTools => {
  const names = new Set<string>();
  for (const tool of list) {
    if (names.has(tool.name)) throw new TypeError(`Program tool ${tool.name} is listed twice`);
    if (tool.definition.callers !== undefined && !tool.definition.callers.includes("tools")) {
      throw new TypeError(`Program tool ${tool.name} cannot be called by tools`);
    }
    names.add(tool.name);
  }
  return {
    only: list,
    names,
    describe: list
      .map(
        (tool) =>
          `- ${tool.name}: ${tool.definition.description}\n  args: ${JSON.stringify(argsSchema(tool))}\n  returns: ${JSON.stringify(returnsSchema(tool))}`,
      )
      .join("\n"),
    typed: PythonSdk.generate(
      list.map((tool) => ({
        name: tool.name,
        description: tool.definition.description,
        args: argsSchema(tool),
        returns: hasStructuredOutput(tool) ? returnsSchema(tool) : undefined,
      })),
    ),
  };
};

/** Where the SDK lives in the sandbox. */
export const SDK_DIR = "/tmp/harness/sdk";

/** The SDK files for `tools`, with their catalog: written before each run, idempotently. */
export const sdkFiles = (
  tools: ProgramTools,
  style: SdkStyle = "generic",
): ReadonlyArray<{ readonly path: string; readonly content: string }> => [
  { path: `${SDK_DIR}/TOOLS.md`, content: `${catalogOf(tools, style)}\n` },
  {
    path: `${SDK_DIR}/call-tool`,
    content: `#!/bin/sh
# call-tool <tool> '<json args>': prints the tool's JSON value; on failure prints the error to stderr, exits 1.
# call-tool --list: the tools, their arguments and what they return.
set -eu
if [ "\${1:-}" = "--list" ]; then cat "${SDK_DIR}/TOOLS.md"; exit 0; fi
tool="$1"
args="\${2:-}"
[ -n "$args" ] || args='{}'
python3 -c 'import json,sys
from harness_tools import call
try:
    print(json.dumps(call(sys.argv[1], json.loads(sys.argv[2]))))
except Exception as e:
    print(e, file=sys.stderr); sys.exit(1)' "$tool" "$args"
`,
  },
  {
    path: `${SDK_DIR}/harness_tools.py`,
    content: `"""Calls the harness's tools from a program in the sandbox: \`tools.get_readings(sensor="t1")\`.

Each call is a keyed nested call of the tool call that started this program: it runs once, and a retry
gets the same answer.
"""
import fcntl, http.client, json, os, time, urllib.error, urllib.request

_BRIDGE = os.environ["HARNESS_BRIDGE"]
_TOKEN = os.environ["HARNESS_TOKEN"]
_SEQ = os.path.join(os.environ.get("HARNESS_RUN_DIR", "/tmp"), "seq")


class ToolError(Exception):
    pass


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


def _refusal(error):
    # Only the bridge's own error is an answer. Anything else (a reset that cut the call, a deploy in progress)
    # never got one, and the call's key makes a retry safe.
    try:
        body = json.loads(error.read())
        if error.code != 504 and body["_tag"].startswith("Bridge"):
            return body["message"]
    except (ValueError, KeyError, TypeError, AttributeError, OSError, http.client.HTTPException):
        pass
    # The API could not read the request: the same one fails again.
    return "Invalid arguments: a JSON object is required" if error.code == 400 else None


def call(tool, args):
    seq = _next_seq()
    body = json.dumps({"_tag": "Call", "tool": tool, "args": args}).encode()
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
            message = _refusal(e)
            if message is not None:
                raise ToolError(message)
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(min(2 ** attempt, 30))
    raise ToolError(f"{tool}: the harness did not answer")


class _Tools:
    def __getattr__(self, name):
        return lambda **args: call(name, args)


tools = _Tools()
${style === "typed" ? tools.typed.module : ""}`,
  },
];

/** What the model reads about the tools, in the style of the SDK it will use. */
export const catalogOf = (tools: ProgramTools, style: SdkStyle): string =>
  style === "typed" ? tools.typed.catalog : tools.describe;

const argsSchema = (tool: AgentTool.Any): Schema.JsonObject =>
  tool.definition.jsonSchema ?? documentOf(tool.definition.parameters);

const hasStructuredOutput = (tool: AgentTool.Any): boolean =>
  // SAFETY: as in `returnsSchema`.
  (tool.definition as { readonly structuredOutput?: Schema.Top | undefined }).structuredOutput !==
  undefined;

const returnsSchema = (tool: AgentTool.Any): Schema.JsonObject => {
  // SAFETY: tools are built by `AgentTool.make`, whose definition keeps `structuredOutput` when given.
  const structured = (tool.definition as { readonly structuredOutput?: Schema.Top | undefined })
    .structuredOutput;
  return structured === undefined ? { type: "string" } : documentOf(structured);
};

const documentOf = (schema: Schema.Top): Schema.JsonObject => {
  const document = Schema.toJsonSchemaDocument(schema);
  // SAFETY: a generated JSON Schema document is JSON.
  const root = document.schema as Schema.JsonObject;
  return Object.keys(document.definitions).length === 0
    ? root
    : // SAFETY: as above.
      { ...root, $defs: document.definitions as Schema.JsonObject };
};
