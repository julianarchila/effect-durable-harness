/**
 * `SandboxProvider` on a Cloudflare Container owned by the Session's Durable Object. The object has one container
 * instance, so every conversation of the Session shares it: a sandbox here is per Session, not per conversation.
 *
 * The container has no internet. Its requests to `http://<bridgeHost>` are intercepted and sent to this Worker's
 * default entrypoint, which hands them to the object (`Bridge.serve`): the bridge needs no public endpoint.
 *
 * A run is a process group started with `setsid`, outside the `exec` that launched it, so it outlives the call and
 * the object's eviction; its command, output, pid and exit code live in `/tmp/harness/runs/<id>`.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import {
  SandboxError,
  SandboxProvider,
  type Handle,
  type ProcessStatus,
  type SandboxRef,
} from "@effect-durable-harness/sandbox/Sandbox";
import * as Cloudflare from "@alchemy.run/cloudflare";
import type { ContainerClient } from "@alchemy.run/cloudflare/Containers";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

export interface CloudflareSandboxOptions {
  /** The host the container's bridge requests go to; intercepted. Default `harness.internal`. */
  readonly bridgeHost?: string | undefined;
}

/** The path prefix, under the bridge host, the Worker routes to an object: `/s/<object id>`. */
export const objectPath = (id: string) => `/s/${id}`;

const RUNS = "/tmp/harness/runs";

/** Claims the run id, then starts the runner detached. Arguments: id, command (base64), cwd, runner (base64). */
const SPAWN = `set -u
mkdir -p ${RUNS}
d=${RUNS}/$1
mkdir "$d" 2>/dev/null || { echo exists; exit 0; }
printf %s "$2" | base64 -d > "$d/cmd"
printf %s "$4" | base64 -d > "$d/run.sh"
HARNESS_RUN_DIR="$d" HARNESS_CWD="$3" setsid sh "$d/run.sh" > /dev/null 2>&1 < /dev/null &
echo $! > "$d/pid"
echo started`;

/** Runs the command, records its exit code, and reports the exit to the bridge. */
const RUNNER = `d="$HARNESS_RUN_DIR"
cd "$HARNESS_CWD" 2>/dev/null || cd /workspace
sh "$d/cmd" > "$d/out" 2>&1
echo $? > "$d/exit.tmp" && mv "$d/exit.tmp" "$d/exit"
python3 - <<'PY'
import json, os, time, urllib.error, urllib.request
code = int(open(os.environ["HARNESS_RUN_DIR"] + "/exit").read())
body = json.dumps({"_tag": "Exit", "exitCode": code}).encode()
for attempt in range(8):
    try:
        urllib.request.urlopen(urllib.request.Request(
            os.environ["HARNESS_BRIDGE"] + "/exit", data=body,
            headers={"authorization": "Bearer " + os.environ["HARNESS_TOKEN"], "content-type": "application/json"},
        ), timeout=30)
        break
    except urllib.error.HTTPError as e:
        if e.code < 500:
            break
        time.sleep(min(2 ** attempt, 30))
    except Exception:
        time.sleep(min(2 ** attempt, 30))
PY`;

const STATUS = `d=${RUNS}/$1
[ -d "$d" ] || { echo missing; exit 0; }
[ -f "$d/exit" ] && { echo "exited $(cat "$d/exit")"; exit 0; }
kill -0 "$(cat "$d/pid" 2>/dev/null)" 2>/dev/null && { echo running; exit 0; }
echo "exited -1"`;

const KILL = `d=${RUNS}/$1
[ -f "$d/exit" ] && exit 0
pid=$(cat "$d/pid" 2>/dev/null) || exit 0
kill -TERM -- "-$pid" 2>/dev/null
exit 0`;

const WRITE = `mkdir -p "$(dirname "$1")" && printf %s "$2" | base64 -d > "$1"`;

const base64 = (text: string) => {
  const bytes = new TextEncoder().encode(text);
  let binary = "";
  for (const byte of bytes) binary += String.fromCharCode(byte);
  return btoa(binary);
};

const decode = (bytes: ArrayBuffer) => new TextDecoder().decode(bytes);

/** A platform failure as a `SandboxError`, its message prefixed with what was being done. */
const failed = (message: string) => (cause: unknown) =>
  new SandboxError({ message: `${message}: ${String(cause)}`, cause });

/**
 * The provider over `container`, the object's `yield* Box` from its isolate phase. Built per instance: it needs
 * the object's state for its id and its Worker's entrypoint.
 */
export const layer = (
  container: ContainerClient,
  options: CloudflareSandboxOptions = {},
): Layer.Layer<SandboxProvider, never, Cloudflare.DurableObjectState> =>
  Layer.effect(
    SandboxProvider,
    Effect.gen(function* () {
      const state = yield* Cloudflare.DurableObjectState;
      const bridgeHost = options.bridgeHost ?? "harness.internal";
      const ref: SandboxRef = { provider: "cloudflare.container", id: state.id.toString() };

      /** Starts the container unless it runs, and routes its bridge requests here. Idempotent. */
      const ready = Host.withRuntimeContext(
        Effect.gen(function* () {
          yield* container.start({ enableInternet: false });
          const entrypoint = yield* state.exports["default"]!({ props: {} });
          // Interceptions are dropped when the container restarts: registered on every use.
          yield* container.interceptOutboundHttp(bridgeHost, entrypoint);
        }),
      ).pipe(Effect.mapError(failed("Cannot start the sandbox")));

      const run = (argv: Array<string>, cwd?: string | undefined) =>
        Host.withRuntimeContext(
          Effect.scoped(
            Effect.flatMap(container.exec(argv, cwd === undefined ? {} : { cwd }), (child) =>
              child.output(),
            ),
          ),
        ).pipe(
          Effect.map((output) => ({
            exitCode: output.exitCode,
            stdout: decode(output.stdout),
            stderr: decode(output.stderr),
          })),
          Effect.mapError(failed("Sandbox command failed")),
        );

      const script = (body: string, ...args: Array<string>) =>
        run(["sh", "-c", body, "sh", ...args]);

      const handle: Handle = {
        ref,
        exec: (command, execOptions) => run(["sh", "-c", command], execOptions?.cwd),
        readFile: (path) =>
          Effect.map(run(["cat", path]), (result) =>
            result.exitCode === 0 ? Option.some(result.stdout) : Option.none(),
          ),
        writeFile: (path, content) =>
          Effect.flatMap(script(WRITE, path, base64(content)), (result) =>
            result.exitCode === 0
              ? Effect.void
              : Effect.fail(
                  new SandboxError({ message: `Cannot write ${path}: ${result.stderr}` }),
                ),
          ),
        spawn: (spawn) =>
          Effect.gen(function* () {
            // The run's environment rides on the runner: exec's own env does not reach a detached child in
            // every runtime, so it is exported in the runner script.
            const exports = Object.entries(spawn.env ?? {})
              .map(([name, value]) => `export ${name}='${value.replaceAll("'", "'\\''")}'`)
              .join("\n");
            const result = yield* script(
              SPAWN,
              spawn.id,
              base64(spawn.command),
              spawn.cwd ?? "/workspace",
              base64(`${exports}\n${RUNNER}`),
            );
            if (result.exitCode !== 0) {
              return yield* new SandboxError({
                message: `Cannot start run ${spawn.id}: ${result.stderr}`,
              });
            }
            return result.stdout.trim() === "exists"
              ? ({ _tag: "AlreadyStarted" } as const)
              : ({ _tag: "Started" } as const);
          }),
        status: (id) =>
          Effect.map(script(STATUS, id), (result): ProcessStatus => {
            const [word, code] = result.stdout.trim().split(" ");
            if (word === "running") return { _tag: "Running" };
            if (word === "exited") return { _tag: "Exited", exitCode: Number(code) };
            return { _tag: "Missing" };
          }),
        output: (id, maxBytes) =>
          Effect.map(
            run(["tail", "-c", String(maxBytes), `${RUNS}/${id}/out`]),
            (result) => result.stdout,
          ),
        kill: (id) => Effect.asVoid(script(KILL, id)),
      };

      return SandboxProvider.of({
        bridgeUrl: `http://${bridgeHost}${objectPath(ref.id)}`,
        ensure: () => Effect.as(ready, ref),
        connect: (stored) =>
          stored.id === ref.id
            ? Effect.as(ready, handle)
            : Effect.fail(
                new SandboxError({ message: `Sandbox ${stored.id} belongs to another object` }),
              ),
        destroy: () =>
          Host.withRuntimeContext(container.destroy()).pipe(
            Effect.mapError(failed("Cannot destroy the sandbox")),
          ),
      });
    }),
  );
