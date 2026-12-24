/**
 * `SandboxProvider` on a Cloudflare Container owned by the Session's Durable Object. The object has one container
 * instance, so every conversation of the Session shares it, forks included: a sandbox here is per Session, not per
 * conversation, and conversations see each other's files and processes.
 *
 * The container stops once the object has been idle for `idleTimeout` (`setInactivityTimeout`); the next use starts
 * it again, empty. A parked run wakes the object at most every eight `checkAfter`s, and each request from its process
 * reaches the object, so a timeout longer than that keeps a running command's container up.
 *
 * The container has no internet. Its requests to `http://<bridgeHost>` are intercepted and sent to this Worker's
 * default entrypoint, which serves `BridgeRoutes` with `forward`: it hands each request to the object that owns the
 * container, whose `bridge` method answers it (`Bridge.serve`). The bridge needs no public endpoint.
 *
 * A run is a process group started with `setsid`, outside the `exec` that launched it, so it outlives the call and
 * the object's eviction; its command, output, pid and exit code live in `/tmp/harness/runs/<id>`.
 */
import * as Host from "@effect-durable-harness/cloudflare/Host";
import { TaskId } from "@effect-durable-harness/core/Ids";
import * as Bridge from "@effect-durable-harness/sandbox/Bridge";
import {
  SandboxError,
  SandboxProvider,
  type Handle,
  type ProcessStatus,
  type SandboxRef,
} from "@effect-durable-harness/sandbox/Sandbox";
import * as Cloudflare from "@alchemy.run/cloudflare";
import type {
  ContainerClient,
  ContainerExecOptions,
  ContainerStartupOptions,
} from "@alchemy.run/cloudflare/Containers";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import { Base64Url } from "effect/encoding";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";
import * as HttpApiEndpoint from "effect/http-api/HttpApiEndpoint";
import * as HttpApiGroup from "effect/http-api/HttpApiGroup";
import * as Etag from "effect/http/Etag";
import * as HttpPlatform from "effect/http/HttpPlatform";
import * as HttpRouter from "effect/http/HttpRouter";
import { HttpServerRequest } from "effect/http/HttpServerRequest";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

export interface CloudflareSandboxOptions {
  /** The host the container's bridge requests go to; intercepted. Default `harness.internal`. */
  readonly bridgeHost?: string | undefined;
  /**
   * How long the object may be idle before its container stops. Longer than eight times the tools' `checkAfter`,
   * or a long command's container stops under it. Default 30 minutes.
   */
  readonly idleTimeout?: Duration.Input | undefined;
  /**
   * The container's machine, from its next start. Default `standard-1`: half a CPU and 4 GB. Cloudflare's own default,
   * `lite` (1/16 of a CPU and 256 MB), costs less but takes 3 s for a command that does nothing and 30 s to import
   * pandas.
   */
  readonly instance?: InstanceSize | undefined;
}

/** A container's machine, as Cloudflare names it, or its own size. */
export type InstanceSize =
  | "lite"
  | "basic"
  | "standard-1"
  | "standard-2"
  | "standard-3"
  | "standard-4"
  | { readonly vcpu: number; readonly memoryMib: number; readonly diskMb: number };

const DEFAULT_HOST = "harness.internal";

/** The path prefix, under the bridge host, the Worker routes to an object: `/s/<object id>`. */
export const objectPath = (id: string) => `/s/${id}`;

/** The containers' requests, for the Worker's API: routed to the object that owns the container by its id. */
export class BridgeRoutes extends HttpApiGroup.make("sandboxBridge").add(
  HttpApiEndpoint.post("call", "/s/:objectId/__harness/bridge/:taskId/:key", {
    params: { objectId: Schema.String, taskId: TaskId, key: Schema.String },
    headers: Bridge.BridgeHeaders,
    payload: Bridge.BridgeMessage,
    success: Bridge.BridgeOk,
    error: Bridge.errors,
  }),
) {}

/** The objects that own sandboxes, as the Worker binds their namespace: each answers `bridge`. */
export interface BridgeObjects<Id, E> {
  readonly idFromString: (id: string) => Id;
  readonly get: (id: Id) => {
    readonly bridge: (
      request: Bridge.BridgeRequest,
    ) => Effect.Effect<Bridge.BridgeOk, Bridge.BridgeError | E>;
  };
}

/**
 * The handler of `BridgeRoutes`' `call`: hands the request to its object. Only an intercepted request carries the
 * bridge host; any other is refused.
 */
export const forward =
  <Id, E>(objects: BridgeObjects<Id, E>, options: { readonly bridgeHost?: string } = {}) =>
  (request: {
    readonly params: { readonly objectId: string; readonly taskId: TaskId; readonly key: string };
    readonly headers: { readonly authorization: string };
    readonly payload: Bridge.BridgeMessage;
  }) =>
    Effect.gen(function* () {
      const http = yield* HttpServerRequest;
      if (http.headers["host"] !== (options.bridgeHost ?? DEFAULT_HOST)) {
        return yield* new Bridge.BridgeUnauthorized({ message: "Not from a container" });
      }
      return yield* objects.get(objects.idFromString(request.params.objectId)).bridge({
        taskId: request.params.taskId,
        key: request.params.key,
        authorization: request.headers.authorization,
        message: request.payload,
      });
    });

// Workers have no file system: the bridge never serves files, and advertises no compression.
const HttpPlatformStub = Layer.succeed(HttpPlatform.HttpPlatform, {
  platform: "web",
  compression: {
    algorithms: new Set<HttpPlatform.CompressionAlgorithm>(),
    compressResponse: (response) => Effect.succeed(response),
  },
  fileResponse: () => Effect.die("HttpPlatform.fileResponse not supported"),
  fileWebResponse: () => Effect.die("HttpPlatform.fileWebResponse not supported"),
});

class BridgeApi extends HttpApi.make("sandboxBridge").add(BridgeRoutes) {}

/**
 * The containers' requests for a Worker that routes by hand: `isBridgeRequest` tells them apart, and this answers
 * them. A Worker with an `HttpApi` adds `BridgeRoutes` to it instead, with `forward`.
 */
export const serve = <Id, E>(
  objects: BridgeObjects<Id, E>,
  options: { readonly bridgeHost?: string } = {},
) => {
  const handle = forward(objects, options);
  return HttpApiBuilder.layer(BridgeApi).pipe(
    Layer.provide(
      HttpApiBuilder.group(BridgeApi, "sandboxBridge", (handlers) =>
        // A failure of the object itself is not the bridge's answer: a 500, which the process retries.
        handlers.handle("call", (request) =>
          Effect.catchIf(
            handle(request),
            (error): error is Exclude<typeof error, Bridge.BridgeError> => !isBridgeError(error),
            Effect.die,
          ),
        ),
      ),
    ),
    Layer.provide([Etag.layer, HttpPlatformStub, Path.layer]),
    HttpRouter.toHttpEffect,
  );
};

const isBridgeError = Schema.is(Schema.Union(Bridge.errors));

/** Whether a request comes from a container, for `serve`. */
export const isBridgeRequest = (
  request: HttpServerRequest,
  options: { readonly bridgeHost?: string } = {},
): boolean => request.headers["host"] === (options.bridgeHost ?? DEFAULT_HOST);

const RUNS = "/tmp/harness/runs";

/**
 * Stores the command (stdin), claims the run id, then starts the runner detached. Arguments: id, cwd, runner. The
 * command is stored before the claim, so a caller cut off while sending it leaves the id free for its rerun.
 */
const SPAWN = `set -u
d=${RUNS}/$1
[ -d "$d" ] && { cat > /dev/null; echo exists; exit 0; }
mkdir -p ${RUNS}
t=$(mktemp -d ${RUNS}/.new.XXXXXX)
cat > "$t/cmd"
printf %s "$3" > "$t/run.sh"
mkdir "$d" 2>/dev/null || { rm -rf "$t"; echo exists; exit 0; }
mv "$t/cmd" "$t/run.sh" "$d" && rmdir "$t"
HARNESS_RUN_DIR="$d" HARNESS_CWD="$2" setsid sh "$d/run.sh" > /dev/null 2>&1 < /dev/null &
echo $! > "$d/pid"
echo started`;

/**
 * Runs the command with bash, or `sh` in an image without it, records its exit code, and reports the exit to the bridge. Python loads what the report needs
 * while the command runs: on Cloudflare its first start after some 15 s took about 10 s, which delayed every exit.
 */
const RUNNER = `python3 - <<'PY'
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
pid=$(cat "$d/pid" 2>/dev/null)
# A killed runner stays a zombie when the image's first process reaps none, and \`kill -0\` still finds it.
kill -0 "$pid" 2>/dev/null && ! grep -q ') Z' "/proc/$pid/stat" 2>/dev/null && { echo running; exit 0; }
echo "exited -1"`;

const KILL = `d=${RUNS}/$1
[ -f "$d/exit" ] && exit 0
pid=$(cat "$d/pid" 2>/dev/null) || exit 0
kill -TERM -- "-$pid" 2>/dev/null || exit 0
# One that ignores the signal is killed; detached, so the caller does not wait for it.
setsid sh -c 'sleep 5; kill -KILL -- "-$1"' sh "$pid" > /dev/null 2>&1 < /dev/null &
exit 0`;

/** Writes stdin to a new file beside `$1`, then moves it there. `$2` is its mode. */
const WRITE = `mkdir -p "$(dirname "$1")" && t=$(mktemp "$1.XXXXXX") && cat > "$t" && chmod "$2" "$t" && mv "$t" "$1"`;

const decode = (bytes: ArrayBuffer) => new TextDecoder().decode(bytes);

/** A platform failure as a `SandboxError`, its message prefixed with what was being done. */
const failed = (message: string) => (cause: unknown) =>
  new SandboxError({ message: `${message}: ${String(cause)}`, cause });

/**
 * The provider over `container`, the object's `yield* Box` from its isolate phase. Built per instance: it needs the
 * object's state for its id, its bridge secret and its Worker's entrypoint. Merge it into the agent's layer
 * (`Layer.provideMerge`) so the object's `bridge` method finds both services in `host.context`.
 */
export const layer = (
  container: ContainerClient,
  options: CloudflareSandboxOptions = {},
): Layer.Layer<SandboxProvider | Bridge.BridgeSecret, never, Cloudflare.DurableObjectState> =>
  Layer.merge(provider(container, options), secret);

const randomSecret = () => Base64Url.encode(crypto.getRandomValues(new Uint8Array(32)));
const SECRET_KEY = "harness.sandbox.secret";

/**
 * The bridge's secret: the object that signs a token is the one that checks it, so it makes its own once and keeps
 * it. Synced before it signs anything: a reset that dropped it would refuse the processes already started.
 */
const secret = Layer.unwrap(
  Effect.gen(function* () {
    const { storage } = (yield* Cloudflare.DurableObjectState).raw;
    const value = yield* Effect.promise(async () => {
      const stored = await storage.get<string>(SECRET_KEY);
      if (stored !== undefined) return stored;
      const made = randomSecret();
      await storage.put(SECRET_KEY, made);
      await storage.sync();
      return made;
    });
    return Bridge.layerSecret(Redacted.make(value));
  }),
);

const provider = (container: ContainerClient, options: CloudflareSandboxOptions) =>
  Layer.effect(
    SandboxProvider,
    Effect.gen(function* () {
      const state = yield* Cloudflare.DurableObjectState;
      const bridgeHost = options.bridgeHost ?? DEFAULT_HOST;
      const idleTimeoutMs = Duration.toMillis(options.idleTimeout ?? "30 minutes");
      const ref: SandboxRef = { provider: "cloudflare.container", id: state.id.toString() };

      /** Starts the container unless it runs, and routes its bridge requests here. Idempotent. */
      const ready = Host.withRuntimeContext(
        Effect.gen(function* () {
          // SAFETY: `instance` is newer than the runtime types this repo resolves; Cloudflare's `start` takes it.
          yield* container.start({
            enableInternet: false,
            instance: options.instance ?? "standard-1",
          } as ContainerStartupOptions);
          yield* container.setInactivityTimeout(idleTimeoutMs);
          const entrypoint = yield* state.exports["default"]!({ props: {} });
          // Interceptions are dropped when the container restarts: registered on every use.
          yield* container.interceptOutboundHttp(bridgeHost, entrypoint);
        }),
      ).pipe(Effect.mapError(failed("Cannot start the sandbox")));

      const run = (
        argv: Array<string>,
        options: {
          readonly cwd?: string | undefined;
          /** An argument holds about 100 KB at most, so data goes here. */
          readonly stdin?: string | Uint8Array | undefined;
        } = {},
      ) => {
        const native: ContainerExecOptions = {};
        if (options.cwd !== undefined) native.cwd = options.cwd;
        const input = options.stdin;
        if (input !== undefined) native.stdin = "pipe";
        return Host.withRuntimeContext(
          Effect.scoped(
            Effect.gen(function* () {
              const child = yield* container.exec(argv, native);
              if (input === undefined || child.stdin === undefined) return yield* child.output();
              const bytes = Predicate.isString(input) ? new TextEncoder().encode(input) : input;
              // A write that fails fails the command: what it read is not the whole input.
              const [, output] = yield* Effect.all(
                [Stream.run(Stream.succeed(bytes), child.stdin), child.output()],
                { concurrency: "unbounded" },
              );
              return output;
            }),
          ),
        ).pipe(Effect.mapError(failed("Sandbox command failed")));
      };

      const script = (
        body: string,
        args: ReadonlyArray<string>,
        stdin?: string | Uint8Array | undefined,
      ) =>
        Effect.map(run(["sh", "-c", body, "sh", ...args], { stdin }), (output) => ({
          exitCode: output.exitCode,
          stdout: decode(output.stdout),
          stderr: decode(output.stderr),
        }));

      const handle: Handle = {
        ref,
        exec: (command, execOptions) =>
          Effect.map(run(["sh", "-c", command], { cwd: execOptions?.cwd }), (output) => ({
            exitCode: output.exitCode,
            stdout: decode(output.stdout),
            stderr: decode(output.stderr),
          })),
        readFile: (path) =>
          Effect.map(run(["cat", path]), (output) =>
            output.exitCode === 0 ? Option.some(new Uint8Array(output.stdout)) : Option.none(),
          ),
        writeFile: (path, content, writeOptions) =>
          Effect.flatMap(
            script(WRITE, [path, writeOptions?.executable === true ? "755" : "644"], content),
            (result) =>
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
              [spawn.id, spawn.cwd ?? "/workspace", `${exports}\n${RUNNER}`],
              spawn.command,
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
          Effect.map(script(STATUS, [id]), (result): ProcessStatus => {
            const [word, code] = result.stdout.trim().split(" ");
            if (word === "running") return { _tag: "Running" };
            if (word === "exited") return { _tag: "Exited", exitCode: Number(code) };
            return { _tag: "Missing" };
          }),
        output: (id, maxBytes) =>
          Effect.map(run(["tail", "-c", String(maxBytes), `${RUNS}/${id}/out`]), (output) =>
            decode(output.stdout),
          ),
        kill: (id) => Effect.asVoid(script(KILL, [id])),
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
