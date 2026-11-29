/**
 * The sandbox's tools. `extension` is the usual entry: a `bash` tool over the conversation's sandbox, the tools
 * its programs may call, and the watchdog task runs need. `bash` and `codeMode` are its parts, for an agent that
 * composes its own.
 *
 * Both tools are durable runs (`Run`). With program tools, the sandbox gets an SDK (`harness_tools` for Python,
 * `call-tool` for the shell) whose calls reach those tools through the bridge.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as ProgramTools from "./ProgramTools.ts";
import * as Run from "./Run.ts";
import { acquire, runId } from "./Sandbox.ts";

/** How a run waits and what it returns. */
export interface RunOptions {
  /** How long a run waits for its exit before it checks on the process. Default 60 seconds. */
  readonly checkAfter?: Duration.Input | undefined;
  /** How many tool calls a process may have in flight. Default 16. */
  readonly window?: number | undefined;
  /** The output a run returns: its tail beyond this. Default 50 KiB. */
  readonly maxOutputBytes?: number | undefined;
}

/** What programs reach, and how the model learns it. */
export interface ProgramOptions {
  /** Tools programs may call. None by default: no SDK is installed. */
  readonly tools?: ReadonlyArray<AgentTool.Any> | undefined;
  /**
   * Where the model learns the tools: in the tool's description (default), or with `call-tool --list` in the
   * sandbox, which keeps the description short however many tools there are.
   */
  readonly catalog?: "description" | "discover" | undefined;
  /** The Python SDK: generated typed functions (default), or `tools.<name>(**args)` resolved at run time. */
  readonly sdk?: ProgramTools.SdkStyle | undefined;
  /** Asks the model to do a task in one program: read, compute and act in the same run. Default true. */
  readonly guidance?: boolean | undefined;
}

export interface BashOptions extends RunOptions, ProgramOptions {}

const runOptions = (options: RunOptions) => ({
  checkAfterMs: Duration.toMillis(options.checkAfter ?? "60 seconds"),
  window: options.window ?? 16,
  maxOutputBytes: options.maxOutputBytes ?? 50 * 1024,
});

const BASH =
  "Run a shell command in this conversation's sandbox, a Linux machine (Python 3) that keeps its files between " +
  "calls. Long commands are fine: the call waits for the command however long it takes.";

const bridgeHelp = (tools: ProgramTools.ProgramTools, options: ProgramOptions) => {
  const style = options.sdk ?? "typed";
  return [
    "",
    "Commands can call the harness's tools: use them for work on data, loops over many tool calls and files.",
    style === "typed"
      ? "Python: `from harness_tools import tools`, then `tools.<name>(...)` with keyword arguments; it returns the typed value below or raises `ToolError`."
      : "Python: `from harness_tools import tools`, then `tools.<name>(**args)` returns the tool's value or raises `ToolError`.",
    "Shell: `call-tool <name> '<json args>'` prints the value as JSON.",
    ...(options.guidance === false
      ? []
      : [
          "Do a task in one program when you can: read the data, compute, and call the tools that act, in the same run, instead of copying results into a second command.",
        ]),
    ...(options.catalog === "discover"
      ? ["Run `call-tool --list` to see the tools, their arguments and what they return."]
      : [
          "",
          style === "typed" ? "Tools (Python signatures):" : "Tools:",
          ProgramTools.catalogOf(tools, style),
        ]),
  ].join("\n");
};

/** Writes the SDK into the sandbox: a first run's step, idempotent. */
const installSdk = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  tools: ProgramTools.ProgramTools,
  style: ProgramTools.SdkStyle,
) {
  const sandbox = yield* acquire(call);
  yield* Effect.forEach(
    ProgramTools.sdkFiles(tools, style),
    (file) => sandbox.writeFile(file.path, file.content),
    { discard: true },
  );
  yield* sandbox.exec(`chmod +x ${ProgramTools.SDK_DIR}/call-tool`);
});

const SDK_ENV = {
  PYTHONPATH: ProgramTools.SDK_DIR,
  PATH: `${ProgramTools.SDK_DIR}:/usr/local/bin:/usr/bin:/bin`,
};

/** A shell command in the conversation's sandbox; with `tools`, it may call them. */
export const bash = (options: BashOptions = {}) => {
  const tools = options.tools === undefined ? undefined : ProgramTools.tools(options.tools);
  const run = runOptions(options);
  return AgentTool.make("bash", {
    description: tools === undefined ? BASH : BASH + bridgeHelp(tools, options),
    parameters: Schema.Struct({ command: Schema.String, cwd: Schema.optional(Schema.String) }),
    details: Run.RunDetails,
    replay: "safe",
    execute: (args, call) =>
      Effect.gen(function* () {
        if (tools !== undefined && call.checkpoint === undefined) {
          yield* installSdk(call, tools, options.sdk ?? "typed");
        }
        return yield* Run.run(call, {
          ...run,
          command: args.command,
          cwd: args.cwd,
          env: tools === undefined ? undefined : SDK_ENV,
          tools: tools?.names ?? new Set(),
        });
      }),
    cancel: (_args, call) => Run.cancel(call),
  });
};

export interface CodeModeOptions extends RunOptions {
  /** Default `run_in_sandbox`. */
  readonly name?: string | undefined;
  readonly tools: ReadonlyArray<AgentTool.Any>;
}

const Language = Schema.Literals(["python", "sh"]);

/** A program in the sandbox that calls `tools`, as its own tool beside `bash`. */
export const codeMode = (options: CodeModeOptions) => {
  const tools = ProgramTools.tools(options.tools);
  const run = runOptions(options);
  return AgentTool.make(options.name ?? "run_in_sandbox", {
    description: [
      "Run a program in this conversation's sandbox (Linux, Python 3, files kept between calls) that can call the tools below.",
      "Use it for work on data: loops over many tool calls, files, packages. Its stdout is the result.",
      "Python: `from harness_tools import tools`, then `tools.<name>(**args)` returns the tool's value or raises `ToolError`.",
      "Shell: `call-tool <name> '<json args>'` prints the value as JSON.",
      "",
      "Tools:",
      tools.describe,
    ].join("\n"),
    parameters: Schema.Struct({ language: Language, code: Schema.String }),
    details: Run.RunDetails,
    replay: "safe",
    execute: (args, call) =>
      Effect.gen(function* () {
        const path = `/tmp/harness/code/${runId(call.key("run"))}.${args.language === "python" ? "py" : "sh"}`;
        if (call.checkpoint === undefined) {
          // Rewritten with the same content by a rerun: idempotent.
          yield* installSdk(call, tools, "generic");
          yield* Effect.flatMap(acquire(call), (sandbox) => sandbox.writeFile(path, args.code));
        }
        return yield* Run.run(call, {
          ...run,
          command: `${args.language === "python" ? "python3" : "sh"} ${path}`,
          env: SDK_ENV,
          tools: tools.names,
        });
      }),
    cancel: (_args, call) => Run.cancel(call),
  });
};

export interface ExtensionOptions<Tools extends ReadonlyArray<AgentTool.Any>> extends BashOptions {
  /** Default `sandbox`. */
  readonly name?: string | undefined;
  /** Tools programs may call, registered with the extension. Give them `callers: ["tools"]` to keep them from the model. */
  readonly tools?: Tools | undefined;
  /** Also offers `run_in_sandbox` (`codeMode`) over the same tools. Default false. */
  readonly codeMode?: boolean | undefined;
}

/** `bash` over the conversation's sandbox, the tools its programs call, and the watchdog task runs need. */
export const extension = <const Tools extends ReadonlyArray<AgentTool.Any> = readonly []>(
  options: ExtensionOptions<Tools> = {},
) => {
  const tools = options.tools ?? [];
  return Extension.make(options.name ?? "sandbox", {
    tasks: [Run.Watchdog],
    tools: [
      bash(options),
      ...(options.codeMode === true
        ? [
            codeMode({
              tools,
              checkAfter: options.checkAfter,
              window: options.window,
              maxOutputBytes: options.maxOutputBytes,
            }),
          ]
        : []),
      ...tools,
    ],
  });
};
