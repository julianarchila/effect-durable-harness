/**
 * The sandbox's tools: `bash`, a durable shell command, and `SandboxCodeMode.make`, a program in the sandbox that
 * calls the harness's tools. Both are durable runs (`Run`); the second also installs the SDK and lets the process
 * reach its `ProgramTools`.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import type { ProgramTools } from "./ProgramTools.ts";
import { SDK_DIR, catalogOf, sdkFiles, type SdkStyle } from "./ProgramTools.ts";
import * as Run from "./Run.ts";
import { acquire, runId } from "./Sandbox.ts";

/** Run tuning shared by the tools. */
export interface RunTuning {
  /** Default 60 s. */
  readonly checkAfterMs?: number | undefined;
  /** Default 16. */
  readonly window?: number | undefined;
  /** Default 50 KiB. */
  readonly maxOutputBytes?: number | undefined;
}

const tuned = (tuning: RunTuning | undefined) => ({
  checkAfterMs: tuning?.checkAfterMs ?? 60_000,
  window: tuning?.window ?? 16,
  maxOutputBytes: tuning?.maxOutputBytes ?? 50 * 1024,
});

export interface BashOptions extends RunTuning {
  /** Tools commands may call through the bridge (`call-tool`, `harness_tools`); none without. */
  readonly tools?: ProgramTools | undefined;
  /**
   * Where the model learns the tools: listed in this tool's description (default), or found in the sandbox with
   * `call-tool --list`, which keeps the description short however many tools there are.
   */
  readonly catalog?: "description" | "discover" | undefined;
  /** The SDK the sandbox gets, and the style the catalog is written in. Default `generic`. */
  readonly sdk?: SdkStyle | undefined;
  /** Asks the model to do a task in one program: read, compute and act in the same run. */
  readonly guidance?: boolean | undefined;
}

const BASH =
  "Run a shell command in this conversation's sandbox, a Linux machine (Python 3) that keeps its files between " +
  "calls. Long commands are fine: the call waits for the command however long it takes.";

const bridgeHelp = (options: BashOptions & { readonly tools: ProgramTools }) => {
  const typed = options.sdk === "typed";
  return [
    "",
    "Commands can call the harness's tools: use them for work on data, loops over many tool calls and files.",
    typed
      ? "Python: `from harness_tools import tools`, then `tools.<name>(...)` with keyword arguments; it returns the typed value below or raises `ToolError`."
      : "Python: `from harness_tools import tools`, then `tools.<name>(**args)` returns the tool's value or raises `ToolError`.",
    "Shell: `call-tool <name> '<json args>'` prints the value as JSON.",
    ...(options.guidance === true
      ? [
          "Do a task in one program when you can: read the data, compute, and call the tools that act, in the same run, instead of copying results into a second command.",
        ]
      : []),
    ...(options.catalog === "discover"
      ? ["Run `call-tool --list` to see the tools, their arguments and what they return."]
      : [
          "",
          typed ? "Tools (Python signatures):" : "Tools:",
          catalogOf(options.tools, typed ? "typed" : "generic"),
        ]),
  ].join("\n");
};

/** Writes the SDK (catalog, `call-tool`, `harness_tools`) into the sandbox: a first run's step, idempotent. */
const installSdk = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  tools: ProgramTools,
  style: SdkStyle = "generic",
) {
  const sandbox = yield* acquire(call);
  yield* Effect.forEach(
    sdkFiles(tools, style),
    (file) => sandbox.writeFile(file.path, file.content),
    {
      discard: true,
    },
  );
  yield* sandbox.exec(`chmod +x ${SDK_DIR}/call-tool`);
});

const SDK_ENV = { PYTHONPATH: SDK_DIR, PATH: `${SDK_DIR}:/usr/local/bin:/usr/bin:/bin` };

export const bash = (options: BashOptions = {}) => {
  const tools = options.tools;
  return AgentTool.make("bash", {
    description: tools === undefined ? BASH : BASH + bridgeHelp({ ...options, tools }),
    parameters: Schema.Struct({
      command: Schema.String,
      cwd: Schema.optional(Schema.String),
    }),
    details: Run.RunDetails,
    replay: "safe",
    execute: (args, call) =>
      Effect.gen(function* () {
        if (tools !== undefined && call.checkpoint === undefined)
          yield* installSdk(call, tools, options.sdk);
        return yield* Run.run(call, {
          ...tuned(options),
          command: args.command,
          cwd: args.cwd,
          env: tools === undefined ? undefined : SDK_ENV,
          tools: tools?.names ?? new Set(),
        });
      }),
    cancel: (_args, call) => Run.cancel(call),
  });
};

export interface SandboxCodeModeOptions extends RunTuning {
  /** Default `run_in_sandbox`. */
  readonly name?: string | undefined;
  readonly tools: ProgramTools;
}

const Language = Schema.Literals(["python", "sh"]);

/** A program in the sandbox that calls `tools`: heavy work on data next to the harness's own tools. */
export const codeMode = (options: SandboxCodeModeOptions) =>
  AgentTool.make(options.name ?? "run_in_sandbox", {
    description: [
      "Run a program in this conversation's sandbox (Linux, Python 3, files kept between calls) that can call the tools below.",
      "Use it for work on data: loops over many tool calls, files, packages. Its stdout is the result.",
      "Python: `from harness_tools import tools`, then `tools.<name>(**args)` returns the tool's value or raises `ToolError`.",
      "Shell: `call-tool <name> '<json args>'` prints the value as JSON.",
      "",
      "Tools:",
      options.tools.describe,
    ].join("\n"),
    parameters: Schema.Struct({ language: Language, code: Schema.String }),
    details: Run.RunDetails,
    replay: "safe",
    execute: (args, call) =>
      Effect.gen(function* () {
        const path = `/tmp/harness/code/${runId(call.key("run"))}.${args.language === "python" ? "py" : "sh"}`;
        if (call.checkpoint === undefined) {
          // Rewritten with the same content by a rerun: idempotent.
          yield* installSdk(call, options.tools);
          yield* Effect.flatMap(acquire(call), (sandbox) => sandbox.writeFile(path, args.code));
        }
        return yield* Run.run(call, {
          ...tuned(options),
          command: `${args.language === "python" ? "python3" : "sh"} ${path}`,
          env: SDK_ENV,
          tools: options.tools.names,
        });
      }),
    cancel: (_args, call) => Run.cancel(call),
  });

/** The sandbox's extension: its tools and the watchdog task they need. */
export const extension = (options: {
  readonly name?: string | undefined;
  readonly tools: ReadonlyArray<AgentTool.Any>;
}) =>
  Extension.make(options.name ?? "sandbox", {
    tasks: [Run.Watchdog],
    tools: options.tools,
  });
