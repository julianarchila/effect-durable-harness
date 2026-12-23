/**
 * The sandbox's tools. `extension` is the usual entry: a `bash` tool over the conversation's sandbox and the tools
 * its programs may call. `bash` is its part, for an agent that composes its own.
 *
 * A command is a durable run (`Run`). With program tools, the sandbox gets a client (`harness_tools` for Python,
 * `call-tool` for the shell) whose calls reach those tools through the bridge.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Run from "./Run.ts";
import { acquire } from "./Sandbox.ts";
import * as ProgramTools from "./internal/programTools.ts";

/** How a run waits and what it returns. */
export interface RunOptions {
  /**
   * How long a run waits for its exit before it first checks on the process; each check that finds it running
   * doubles the wait, up to eight times this. Default 60 seconds.
   */
  readonly checkAfter?: Duration.Input | undefined;
  /** The output a run returns: its tail beyond this. Default 50 KiB. */
  readonly maxOutputBytes?: number | undefined;
}

/** What programs reach, and how the model learns it. */
export interface ProgramOptions {
  /** Tools programs may call. None by default: no client is installed. */
  readonly tools?: ReadonlyArray<AgentTool.Any> | undefined;
  /**
   * Where the model learns the tools: in the tool's description (default), or with `call-tool --list` in the
   * sandbox, which keeps the description short however many tools there are.
   */
  readonly catalog?: "description" | "discover" | undefined;
}

export interface BashOptions extends RunOptions, ProgramOptions {
  /**
   * What the model should know of the machine, which only its image's author does: what is installed, whether it
   * has internet, where files go. E.g. `Python 3.12 with pandas. No internet.`
   */
  readonly environment?: string | undefined;
}

const runOptions = (options: RunOptions) => ({
  checkAfterMs: Duration.toMillis(options.checkAfter ?? "60 seconds"),
  maxOutputBytes: options.maxOutputBytes ?? 50 * 1024,
});

const BASH =
  "Run a shell command in this conversation's sandbox, a Linux machine. Its files stay between calls, but a machine " +
  "left idle for long may be replaced by an empty one. The call waits for the command however long it takes.";

const bridgeHelp = (tools: ProgramTools.ProgramTools, options: ProgramOptions) =>
  [
    "",
    "Commands can call the harness's tools: use them for work on data, loops over many tool calls and files.",
    "Python: `from harness_tools import tools`, then call a tool as its signature says; it returns plain data (dicts, lists) or raises `ToolError`.",
    "Shell: `call-tool <name> '<json args>'` prints the value as JSON.",
    "Each call takes a moment: make many of them at once, with a `ThreadPoolExecutor` of up to 16.",
    "Do a task in one program when you can: read the data, compute, and call the tools that act, in the same run, instead of copying results into a second command.",
    ...(options.catalog === "discover"
      ? ["Run `call-tool --list` to see the tools, their arguments and what they return."]
      : ["", "Tools:", ...Object.values(tools.signatures)]),
  ].join("\n");

/** Writes the client into the sandbox: a first run's step, idempotent. */
const installSdk = Effect.fnUntraced(function* (
  call: AgentTool.Call,
  tools: ProgramTools.ProgramTools,
) {
  const sandbox = yield* acquire(call);
  yield* Effect.forEach(
    ProgramTools.sdkFiles(tools),
    (file) => sandbox.writeFile(file.path, file.content, { executable: file.executable }),
    { concurrency: "unbounded", discard: true },
  );
});

const SDK_ENV = {
  PYTHONPATH: ProgramTools.SDK_DIR,
  PATH: `${ProgramTools.SDK_DIR}:/usr/local/bin:/usr/bin:/bin`,
};

/** A shell command in the conversation's sandbox; with `tools`, it may call them. */
export const bash = (options: BashOptions = {}) => {
  const tools = options.tools === undefined ? undefined : ProgramTools.tools(options.tools);
  const run = runOptions(options);
  const about = options.environment === undefined ? BASH : `${BASH}\n${options.environment}`;
  return AgentTool.make("bash", {
    description: tools === undefined ? about : about + bridgeHelp(tools, options),
    parameters: Schema.Struct({
      command: Schema.String.annotate({ description: "A shell script: one line or several." }),
      cwd: Schema.optional(
        Schema.String.annotate({
          description: "The directory to run in. Default: the sandbox's own.",
        }),
      ),
    }),
    details: Run.RunDetails,
    replay: "safe",
    outputLimits: { retain: "tail", maxBytes: run.maxOutputBytes },
    execute: (args, call) =>
      Effect.gen(function* () {
        if (tools !== undefined && call.checkpoint === undefined) {
          yield* installSdk(call, tools);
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

export interface ExtensionOptions<Tools extends ReadonlyArray<AgentTool.Any>> extends BashOptions {
  /** Default `sandbox`. */
  readonly name?: string | undefined;
  /** Tools programs may call, registered with the extension. Give them `callers: ["tools"]` to keep them from the model. */
  readonly tools?: Tools | undefined;
}

/** `bash` over the conversation's sandbox, and the tools its programs call. */
export const extension = <const Tools extends ReadonlyArray<AgentTool.Any> = readonly []>(
  options: ExtensionOptions<Tools> = {},
) => {
  return Extension.make(options.name ?? "sandbox", {
    tools: [bash(options), ...(options.tools ?? [])],
  });
};
