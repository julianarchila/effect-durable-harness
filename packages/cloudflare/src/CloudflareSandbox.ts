/**
 * The Session's sandbox on Cloudflare: `SandboxProvider` over a Container owned by the Session's Durable Object, whose
 * one container is the sandbox.
 *
 * ```ts
 * export class Box extends Cloudflare.Container<Box>()("Box", {
 *   schedulingPolicy: "durable_object",
 *   context: `${import.meta.dirname}/../container`,
 * }) {}
 *
 * export interface SessionMethods extends CloudflareSandbox.Methods {
 *   readonly destroy: () => Effect.Effect<void, Host.AgentError | Sandbox.SandboxError>;
 * }
 *
 * export class Session extends Cloudflare.DurableObject<Session, SessionMethods>()("Session", {
 *   errors: [...Host.errors, ...CloudflareSandbox.errors],
 * }) {}
 *
 * export const SessionLive = Session.make(
 *   Effect.gen(function* () {
 *     const box = yield* Box;
 *     const agent = yield* Host.agent(ChatAgent.pipe(Layer.provideMerge(CloudflareSandbox.layer(box))));
 *     return Effect.gen(function* () {
 *       const host = yield* agent.start;
 *       return host.methods<SessionMethods>({
 *         ...CloudflareSandbox.methods(host),
 *         destroy: () => host.destroy(Sandbox.destroy),
 *       });
 *     });
 *   }),
 * );
 * ```
 *
 * The Worker's `fetch` is `CloudflareSandbox.route(yield* Session, app)`.
 *
 * The container stops once the object has been idle for `idleTimeout` (`setInactivityTimeout`); the next use starts
 * it again, empty. A parked run wakes the object at most every eight `checkAfter`s, and each request from its process
 * reaches the object, so a timeout longer than that keeps a running command's container up.
 *
 * The container has no internet. Cloudflare intercepts its requests to the bridge and sends them to this Worker's
 * default entrypoint, where `route` hands each to the object that owns the container (`methods`). The bridge needs no
 * public endpoint.
 */
import type { Harness } from "@effect-durable-harness/core/Harness";
import { TaskId } from "@effect-durable-harness/core/Ids";
import * as Bridge from "@effect-durable-harness/sandbox/Bridge";
import * as Posix from "@effect-durable-harness/sandbox/Posix";
import {
  SandboxError,
  type SandboxRef,
  Unavailable,
} from "@effect-durable-harness/sandbox/Sandbox";
import { SandboxProvider } from "@effect-durable-harness/sandbox/SandboxProvider";
import * as Cloudflare from "@alchemy.run/cloudflare";
import type {
  ContainerClient,
  ContainerExecOptions,
  ContainerStartupOptions,
} from "@alchemy.run/cloudflare/Containers";
import type * as Context from "effect/Context";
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
import type { HttpServerError } from "effect/http/HttpServerError";
import type { HttpServerResponse } from "effect/http/HttpServerResponse";
import * as Layer from "effect/Layer";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Host from "./Host.ts";

/**
 * How the Session's container runs.
 *
 * @category models
 * @since 0.4.0
 */
export interface Options {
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

/**
 * A container's machine, as Cloudflare names it, or its own size.
 *
 * @category models
 * @since 0.4.0
 */
export type InstanceSize =
  | "lite"
  | "basic"
  | "standard-1"
  | "standard-2"
  | "standard-3"
  | "standard-4"
  | { readonly vcpu: number; readonly memoryMib: number; readonly diskMb: number };

/** The host the container's bridge requests go to. It names nothing: the platform intercepts it. */
const BRIDGE_HOST = "harness.internal";

/** The containers' requests, routed to the object that owns the container by its id. */
class BridgeApi extends HttpApi.make("sandboxBridge").add(
  HttpApiGroup.make("sandboxBridge").add(
    HttpApiEndpoint.post("call", `/s/:objectId${Bridge.PATH_PREFIX}/:taskId/:key`, {
      params: { objectId: Schema.String, taskId: TaskId, key: Schema.String },
      headers: Bridge.BridgeHeaders,
      payload: Bridge.BridgeMessage,
      success: Bridge.BridgeOk,
      error: Bridge.errors,
    }),
  ),
) {}

/**
 * What an object that owns a sandbox answers, among its own methods.
 *
 * @category bridge
 * @since 0.4.0
 */
export interface Methods {
  /** Answers a request of the container, which `route` hands over. */
  readonly bridge: (
    request: Bridge.BridgeRequest,
  ) => Effect.Effect<Bridge.BridgeOk, Bridge.BridgeError>;
}

/**
 * `Methods` for a started instance: spread them into `host.methods`.
 *
 * @category bridge
 * @since 0.4.0
 */
export const methods = (host: {
  readonly context: Context.Context<Harness | Bridge.BridgeSecret>;
}): Methods => ({
  bridge: (request) => Bridge.serve(request).pipe(Effect.provideContext(host.context)),
});

/**
 * The failures of `Methods` and of the sandbox, for the object's `errors`.
 *
 * @category errors
 * @since 0.4.0
 */
export const errors = [...Bridge.errors, SandboxError] as const;

/**
 * The objects that own sandboxes, as the Worker binds their namespace.
 *
 * @category bridge
 * @since 0.4.0
 */
export interface Objects<Id, E> {
  readonly idFromString: (id: string) => Id;
  readonly get: (id: Id) => {
    readonly bridge: (
      request: Bridge.BridgeRequest,
    ) => Effect.Effect<Bridge.BridgeOk, Bridge.BridgeError | E>;
  };
}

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

/** Hands each request of a container to the object that owns it. */
const serve = <Id, E>(objects: Objects<Id, E>) =>
  HttpApiBuilder.layer(BridgeApi).pipe(
    Layer.provide(
      HttpApiBuilder.group(BridgeApi, "sandboxBridge", (handlers) =>
        handlers.handle("call", ({ params, headers, payload }) =>
          Effect.suspend(() =>
            objects.get(objects.idFromString(params.objectId)).bridge({
              taskId: params.taskId,
              key: params.key,
              authorization: headers.authorization,
              message: payload,
            }),
          ).pipe(
            // A failure of the object itself is not the bridge's answer: a 500, which the process retries.
            Effect.catch((error) =>
              isBridgeError(error) ? Effect.fail(error) : Effect.die(error),
            ),
          ),
        ),
      ),
    ),
    Layer.provide([Etag.layer, HttpPlatformStub, Path.layer, FileSystem.layerNoop({})]),
    HttpRouter.toHttpEffect,
  );

const isBridgeError = Schema.is(Schema.Union(Bridge.errors));

/**
 * The Worker's `fetch`: the containers' requests go to the object that owns each, and every other one to `app`. Yield
 * it in the Worker's constructor.
 *
 * ```ts
 * const sessions = yield* Session;
 * return { fetch: yield* CloudflareSandbox.route(sessions, app) };
 * ```
 *
 * @category bridge
 * @since 0.4.0
 */
export const route = <Id, E, AppE, AppR>(
  objects: Objects<Id, E>,
  app: Effect.Effect<HttpServerResponse, AppE, AppR>,
): Effect.Effect<
  Effect.Effect<HttpServerResponse, HttpServerError | AppE, HttpServerRequest | Scope.Scope | AppR>,
  never,
  Scope.Scope
> =>
  Effect.map(serve(objects), (bridge) =>
    Effect.flatMap(
      HttpServerRequest,
      (
        request,
      ): Effect.Effect<
        HttpServerResponse,
        HttpServerError | AppE,
        HttpServerRequest | Scope.Scope | AppR
      > =>
        // Only an intercepted request carries the bridge's host: the platform routes no public one by it.
        request.headers["host"] === BRIDGE_HOST ? bridge : app,
    ),
  );

/** A platform failure as a `SandboxError`, its message prefixed with what was being done. */
const failed = (message: string) => (cause: unknown) =>
  new SandboxError({
    reason: new Unavailable({ message: `${message}: ${String(cause)}`, cause }),
  });

/**
 * The provider over `container`, the object's `yield* Box` from its isolate phase. Built per instance: it needs the
 * object's state for its id, its bridge secret and its Worker's entrypoint. Merge it into the agent's layer
 * (`Layer.provideMerge`): `methods` and `Sandbox.forSession` find its services in `host.context`.
 *
 * @category layers
 * @since 0.4.0
 */
export const layer = (
  container: ContainerClient,
  options: Options = {},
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
    const stored = yield* Effect.tryPromise(() => storage.get<string>(SECRET_KEY));
    const value = stored ?? randomSecret();
    if (stored === undefined) {
      yield* Effect.tryPromise(() => storage.put(SECRET_KEY, value));
      yield* Effect.tryPromise(() => storage.sync());
    }
    return Bridge.layerSecret(Redacted.make(value));
    // Storage that fails here fails the object's start, which its fallback alarm repeats.
  }).pipe(Effect.orDie),
);

const provider = (container: ContainerClient, options: Options) =>
  Layer.effect(
    SandboxProvider,
    Effect.gen(function* () {
      const state = yield* Cloudflare.DurableObjectState;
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
          yield* container.interceptOutboundHttp(BRIDGE_HOST, entrypoint);
        }),
      ).pipe(Effect.mapError(failed("Cannot start the sandbox")));

      const exec: Posix.Exec = (argv, { cwd, stdin }) => {
        const native: ContainerExecOptions = {};
        if (cwd !== undefined) native.cwd = cwd;
        if (stdin !== undefined) native.stdin = "pipe";
        return Host.withRuntimeContext(
          Effect.scoped(
            Effect.gen(function* () {
              const child = yield* container.exec([...argv], native);
              if (stdin === undefined) return yield* child.output();
              if (child.stdin === undefined) return yield* Effect.fail("it takes no input");
              const input = Predicate.isString(stdin) ? new TextEncoder().encode(stdin) : stdin;
              // A write that fails fails the program: what it read is not the whole input.
              const [, output] = yield* Effect.all(
                [Stream.run(Stream.succeed(input), child.stdin), child.output()],
                { concurrency: "unbounded" },
              );
              return output;
            }),
          ),
        ).pipe(
          Effect.mapBoth({
            onFailure: failed("The sandbox did not run the command"),
            onSuccess: ({ exitCode, stdout, stderr }) => ({
              exitCode,
              stdout: new Uint8Array(stdout),
              stderr: new Uint8Array(stderr),
            }),
          }),
        );
      };

      return SandboxProvider.of({
        bridgeUrl: `http://${BRIDGE_HOST}/s/${ref.id}`,
        // The object has one container, so one sandbox, whatever the key.
        ensure: () => Effect.as(ready, ref),
        connect: () => Effect.as(ready, Posix.make(ref, exec)),
        destroy: () =>
          Host.withRuntimeContext(container.destroy()).pipe(
            Effect.mapError(failed("Cannot destroy the sandbox")),
          ),
      });
    }),
  );
