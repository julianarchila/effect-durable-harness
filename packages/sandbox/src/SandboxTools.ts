/**
 * The sandbox's tools. `extension` is the usual entry: a `bash` tool over the Session's sandbox and the tools its
 * programs may call. `bash` is its part, for an agent that composes its own.
 *
 * A command is a durable run: the call holds nothing while it waits, and survives restarts. With program tools, the
 * sandbox gets a client (`harness_tools` for Python, `call-tool` for the shell) whose calls reach those tools through
 * the bridge.
 */
import * as AgentTool from "@effect-durable-harness/core/AgentTool";
import * as Extension from "@effect-durable-harness/core/Extension";
import type { CommitError } from "@effect-durable-harness/core/Session";
import type { InvalidSignal } from "@effect-durable-harness/core/Signal";
import type { RuntimeDocumentError } from "@effect-durable-harness/core/Task";
import * as Duration from "effect/Duration";
import * as Schema from "effect/Schema";
import * as ProgramTools from "./internal/programTools.ts";
import * as Run from "./internal/run.ts";
import type { BridgeSecret } from "./Bridge.ts";
import type { SandboxError } from "./Sandbox.ts";
import type { SandboxProvider } from "./SandboxProvider.ts";

/**
 * How a run waits and what it returns.
 *
 * @category models
 * @since 0.4.0
 */
export interface RunOptions {
  /**
   * How long a run waits for its exit before it first checks on the process; each check that finds it running
   * doubles the wait, up to eight times this. Default 60 seconds.
   */
  readonly checkAfter?: Duration.Input | undefined;
  /** The output a run returns: its tail beyond this. Default 50 KiB. */
  readonly maxOutputBytes?: number | undefined;
}

/**
 * What programs reach, and how the model learns it.
 *
 * @category models
 * @since 0.4.0
 */
export interface ProgramOptions {
  /**
   * Tools programs may call; none by default, and no client is installed. The agent must have them too: `extension`
   * registers them, and `bash` alone leaves it to you. One listed twice, or that `callers` keeps from programs, throws.
   */
  readonly tools?: ReadonlyArray<AgentTool.Any> | undefined;
  /**
   * Where the model learns the tools: in the tool's description (default), or with `call-tool --list` in the
   * sandbox, which keeps the description short however many tools there are.
   */
  readonly catalog?: "description" | "discover" | undefined;
}

/**
 * Options of `bash`.
 *
 * @category models
 * @since 0.4.0
 */
export interface BashOptions extends RunOptions, ProgramOptions {
  /**
   * What the model should know of the machine, which only its image's author does: what is installed, whether it
   * has internet, where files go. E.g. `Python 3.12 with pandas. No internet.`
   */
  readonly environment?: string | undefined;
}

const BASH =
  "Run a shell command in this session's sandbox, a Linux machine. Its files stay between calls, but a machine " +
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

/**
 * What a `bash` call reports besides its output: its process, and how it ended (`lost` when the sandbox no longer had
 * it or stopped answering).
 *
 * @category models
 * @since 0.4.0
 */
export const BashDetails = Schema.Struct({
  runId: Schema.String,
  exitCode: Schema.optionalKey(Schema.Number),
  status: Schema.Literals(["running", "exited", "lost"]),
});
export type BashDetails = typeof BashDetails.Type;

/**
 * The `bash` tool.
 *
 * @category models
 * @since 0.4.0
 */
export type Bash = AgentTool.AgentTool<
  { readonly command: string; readonly cwd?: string | undefined },
  BashDetails,
  SandboxError | AgentTool.InvalidNestedCall | InvalidSignal | CommitError | RuntimeDocumentError,
  SandboxProvider | BridgeSecret,
  Schema.Json
>;

/**
 * A shell command in the Session's sandbox; with `tools`, it may call them.
 *
 * @category constructors
 * @since 0.4.0
 */
export const bash = (options: BashOptions = {}): Bash => {
  const tools = options.tools?.length ? ProgramTools.tools(options.tools) : undefined;
  const checkAfterMs = Duration.toMillis(options.checkAfter ?? "60 seconds");
  const maxOutputBytes = options.maxOutputBytes ?? 50 * 1024;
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
    details: BashDetails,
    replay: "safe",
    outputLimits: { retain: "tail", maxBytes: maxOutputBytes },
    execute: ({ command, cwd }, call) =>
      Run.run(call, { command, cwd, tools, checkAfterMs, maxOutputBytes }),
    cancel: (_args, call) => Run.cancel(call),
  });
};

/**
 * Options of `extension`.
 *
 * @category models
 * @since 0.4.0
 */
export interface ExtensionOptions<Tools extends ReadonlyArray<AgentTool.Any>> extends BashOptions {
  /** Default `sandbox`. */
  readonly name?: string | undefined;
  /** Tools programs may call, registered with the extension. Give them `callers: ["tools"]` to keep them from the model. */
  readonly tools?: Tools | undefined;
}

/**
 * `bash` over the Session's sandbox, and the tools its programs call.
 *
 * @category constructors
 * @since 0.4.0
 */
export const extension = <const Tools extends ReadonlyArray<AgentTool.Any> = readonly []>(
  options: ExtensionOptions<Tools> = {},
): Extension.Extension<readonly [], readonly [Bash, ...Tools], readonly [], readonly []> => {
  // SAFETY: `Tools` is inferred from `options.tools`, and is `readonly []` when that is absent.
  const tools = (options.tools ?? []) as Tools;
  return Extension.make(options.name ?? "sandbox", { tools: [bash(options), ...tools] });
};
