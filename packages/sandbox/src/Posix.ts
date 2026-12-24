/**
 * A `Sandbox` over a Linux machine that can run a program to its end. The image needs `sh`, `setsid` (util-linux) and
 * `python3`; commands run with `bash` where there is one.
 *
 * A process is a process group started with `setsid`, outside the program that launched it, so it outlives its caller.
 * Its command, output, pid and exit code live in `/tmp/harness/runs/<id>`.
 */
import type { OutputSkip } from "@effect-durable-harness/core/AgentTool";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import {
  Refused,
  SandboxError,
  type ProcessStatus,
  type Sandbox,
  type SandboxRef,
} from "./Sandbox.ts";

/**
 * Options of `Exec`.
 *
 * @stability unstable
 * @category models
 * @since 0.4.0
 */
export interface ExecOptions {
  /** Default: the image's working directory. */
  readonly cwd?: string | undefined;
  /** The program's whole input. An argument holds about 100 KB at most, so data comes here. */
  readonly stdin?: string | Uint8Array | undefined;
}

/**
 * A program run to its end, with the bytes it wrote.
 *
 * @stability unstable
 * @category models
 * @since 0.4.0
 */
export interface ExecOutput {
  readonly exitCode: number;
  readonly stdout: Uint8Array;
  readonly stderr: Uint8Array;
}

/**
 * Runs the program `argv` in the machine to its end.
 *
 * @stability unstable
 * @category models
 * @since 0.4.0
 */
export type Exec = (
  argv: ReadonlyArray<string>,
  options: ExecOptions,
) => Effect.Effect<ExecOutput, SandboxError>;

const RUNS = "/tmp/harness/runs";

/**
 * Stores the command (stdin), then starts the runner detached. Arguments: id, cwd, runner, the command's bytes. Cut off
 * anywhere, a rerun does it again: only one runner of an id gets past its claim. A caller that goes away ends the
 * input early, and half a command must not run.
 */
const SPAWN = `set -u
for program in python3 setsid; do
  command -v "$program" > /dev/null || { echo "the image has no $program" >&2; exit 1; }
done
d=${RUNS}/$1
[ -e "$d/started" ] && { cat > /dev/null; exit 0; }
mkdir -p "$d" || exit 1
t=$(mktemp -d ${RUNS}/.new.XXXXXX) || exit 1
cat > "$t/cmd" && printf %s "$3" > "$t/run.sh" || exit 1
[ "$(($(wc -c < "$t/cmd")))" -eq "$4" ] || { rm -r "$t"; echo "the command was cut off" >&2; exit 1; }
mv "$t/cmd" "$t/run.sh" "$d" && rmdir "$t" || exit 1
HARNESS_RUN_DIR="$d" HARNESS_CWD="\${2:-$PWD}" setsid sh "$d/run.sh" > /dev/null 2>&1 < /dev/null &
exit 0`;

/**
 * Claims the id, records its pid, runs the command, records its exit code and posts it to the bridge. It looks for
 * `killed` once its pid is there, and `KILL` looks for the pid once `killed` is there, so one always sees the other.
 *
 * The claim is a file the shell creates only if there is none (`set -C`). Not `mkdir`: the one of Ubuntu 26.04 (uutils)
 * let two callers that race both succeed.
 *
 * Python loads what the report needs while the command runs: on Cloudflare its first start after some 15 s took about
 * 10 s, which delayed every exit.
 */
const RUNNER = `(set -C; : > "$HARNESS_RUN_DIR/started") 2>/dev/null || exit
echo $$ > "$HARNESS_RUN_DIR/pid.new" && mv "$HARNESS_RUN_DIR/pid.new" "$HARNESS_RUN_DIR/pid"
[ -e "$HARNESS_RUN_DIR/killed" ] && exit
python3 - <<'PY'
import os, shutil, subprocess
d = os.environ["HARNESS_RUN_DIR"]
cwd = os.environ["HARNESS_CWD"]
command = None
with open(d + "/out", "wb") as out:
    if os.path.isdir(cwd):
        command = subprocess.Popen([shutil.which("bash") or "sh", d + "/cmd"], cwd=cwd, stdin=subprocess.DEVNULL, stdout=out, stderr=out)
    else:
        out.write(f"The directory {cwd} does not exist\\n".encode())
import json, time, urllib.error, urllib.request
code = 1 if command is None else command.wait()
# Killed by a signal: the shell's convention.
if code < 0:
    code = 128 - code
with open(d + "/exit.tmp", "w") as file:
    file.write(str(code))
os.rename(d + "/exit.tmp", d + "/exit")
body = json.dumps({"_tag": "Exit", "exitCode": code}).encode()
for attempt in range(8):
    try:
        urllib.request.urlopen(urllib.request.Request(
            os.environ["HARNESS_BRIDGE"] + "/exit", data=body,
            headers={"authorization": "Bearer " + os.environ["HARNESS_TOKEN"], "content-type": "application/json"},
        ), timeout=30)
        break
    except urllib.error.HTTPError as e:
        # Final only when the bridge itself refused it; a reset or a deploy in progress answers without it.
        if e.code < 500 and b'"_tag"' in e.read():
            break
    except Exception:
        pass
    time.sleep(min(2 ** attempt, 30))
PY`;

const STATUS = `d=${RUNS}/$1
[ -d "$d" ] || { echo missing; exit 0; }
[ -f "$d/exit" ] && { echo "exited $(cat "$d/exit")"; exit 0; }
if [ -f "$d/pid" ]; then
  pid=$(cat "$d/pid")
  # A killed runner stays a zombie when the image's first process reaps none, and \`kill -0\` still finds it.
  kill -0 "$pid" 2>/dev/null && ! grep -q ') Z' "/proc/$pid/stat" 2>/dev/null && { echo running; exit 0; }
elif [ ! -e "$d/killed" ]; then
  # Its runner is about to start.
  echo running; exit 0
fi
echo "exited -1"`;

/** One that has not started finds `killed`, and never does. */
const KILL = `d=${RUNS}/$1
mkdir -p "$d" && : > "$d/killed" || exit 1
[ -f "$d/exit" ] && exit 0
[ -f "$d/pid" ] || exit 0
pid=$(cat "$d/pid")
# No \`--\`: the \`kill\` of dash and busybox takes it for a pid.
kill -TERM "-$pid" 2>/dev/null || exit 0
# One that ignores the signal is killed; detached, so the caller does not wait for it.
setsid sh -c 'sleep 5; kill -KILL "-$1"' sh "$pid" > /dev/null 2>&1 < /dev/null &
exit 0`;

/** First line: the bytes left out, their newlines, and whether they end with one (1). Then the last `$2` bytes. */
const OUTPUT = `f=${RUNS}/$1/out
[ -f "$f" ] || { echo 0 0 0; exit 0; }
size=$(($(wc -c < "$f")))
[ "$size" -gt "$2" ] || { echo 0 0 0; head -c "$size" "$f"; exit 0; }
skip=$((size - $2))
echo "$skip $(($(head -c "$skip" "$f" | wc -l))) $(($(head -c "$skip" "$f" | tail -c 1 | wc -l)))"
head -c "$size" "$f" | tail -c "$2"`;

/** Writes stdin, `$3` bytes, to a new file beside `$1`, then moves it there. `$2` is its mode. */
const WRITE = `case $1 in /*) f=$1 ;; *) f=./$1 ;; esac
mkdir -p "$(dirname "$f")" && t=$(mktemp "$f.XXXXXX") && cat > "$t" || exit 1
[ "$(($(wc -c < "$t")))" -eq "$3" ] || { rm "$t"; echo "the content was cut off" >&2; exit 1; }
chmod "$2" "$t" && mv "$t" "$f"`;

const NEWLINE = 10;

const encode = (text: string) => new TextEncoder().encode(text);
const decode = (bytes: Uint8Array) => new TextDecoder().decode(bytes);
const quote = (text: string) => `'${text.replaceAll("'", "'\\''")}'`;

/**
 * The sandbox of the machine `ref` names, in which `exec` runs programs.
 *
 * @stability unstable
 * @category constructors
 * @since 0.4.0
 */
export const make = (ref: SandboxRef, exec: Exec): Sandbox => {
  /** Runs one of the scripts above with `args`; answers what it wrote. */
  const script = (failure: string, body: string, args: ReadonlyArray<string>, stdin?: Uint8Array) =>
    Effect.flatMap(exec(["sh", "-c", body, "sh", ...args], { stdin }), (result) =>
      result.exitCode === 0
        ? Effect.succeed(result.stdout)
        : Effect.fail(
            new SandboxError({
              reason: new Refused({ message: `${failure}: ${decode(result.stderr).trim()}` }),
            }),
          ),
    );

  return {
    ref,
    exec: (command, options) =>
      Effect.map(exec(["sh", "-c", command], { cwd: options?.cwd }), (result) => ({
        exitCode: result.exitCode,
        stdout: decode(result.stdout),
        stderr: decode(result.stderr),
      })),
    readFile: (path) =>
      Effect.map(exec(["cat", "--", path], {}), (result) =>
        result.exitCode === 0 ? Option.some(result.stdout) : Option.none(),
      ),
    writeFile: (path, content, options) => {
      const mode = options?.executable === true ? "755" : "644";
      const bytes = Predicate.isString(content) ? encode(content) : content;
      const args = [path, mode, String(bytes.length)];
      return Effect.asVoid(script(`Cannot write ${path}`, WRITE, args, bytes));
    },
    spawn: ({ id, command, cwd, searchPaths, bridge }) => {
      // Exported by the runner: a program's own environment does not reach a detached child in every runtime.
      const environment = [
        `export HARNESS_BRIDGE=${quote(bridge.url)} HARNESS_TOKEN=${quote(bridge.token)}`,
        ...Object.entries(searchPaths ?? {}).map(
          ([name, directory]) => `export ${name}=${quote(directory)}"\${${name}:+:$${name}}"`,
        ),
      ].join("\n");
      const bytes = encode(command);
      const args = [id, cwd ?? "", `${environment}\n${RUNNER}`, String(bytes.length)];
      return Effect.asVoid(script("Cannot start the command", SPAWN, args, bytes));
    },
    status: (id) =>
      Effect.map(script("Cannot check on the command", STATUS, [id]), (stdout): ProcessStatus => {
        const [word, code] = decode(stdout).trim().split(" ");
        if (word === "running") return { _tag: "Running" };
        if (word === "exited") return { _tag: "Exited", exitCode: Number(code) };
        return { _tag: "Missing" };
      }),
    output: (id, maxBytes) =>
      Effect.map(script("Cannot read the output", OUTPUT, [id, String(maxBytes)]), (stdout) => {
        const head = stdout.indexOf(NEWLINE);
        const [bytes = 0, newlines = 0, ends] = decode(stdout.subarray(0, head))
          .split(" ")
          .map(Number);
        const kept = stdout.subarray(head + 1);
        if (bytes === 0) return { text: decode(kept), skipped: undefined };
        // The cut may fall inside a character, whose rest is left out too.
        let rest = 0;
        while (rest < 3 && ((kept[rest] ?? 0) & 0xc0) === 0x80) rest++;
        const skipped: OutputSkip = {
          bytes: bytes + rest,
          newlines,
          endsWithNewline: ends === 1 && rest === 0,
        };
        return { text: decode(kept.subarray(rest)), skipped };
      }),
    kill: (id) => Effect.asVoid(script("Cannot stop the command", KILL, [id])),
  };
};
