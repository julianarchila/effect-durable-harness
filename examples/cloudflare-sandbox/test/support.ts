// The example's API as the tests call it: `HttpApiClient` over `ExampleApi`, retried while a fresh deployment or a
// container's first start answers with errors, and bounded polling of a Session's status.
import type * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as HttpApiClient from "effect/http-api/HttpApiClient";
import * as Schedule from "effect/Schedule";
import { ExampleApi, type SessionStatus } from "../src/protocol.ts";

const retried = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(Effect.retry({ schedule: Schedule.spaced("1 second"), times: 60 }), Effect.orDie);

const client = (url: string) => HttpApiClient.make(ExampleApi, { baseUrl: url });

export const submit = (url: string, name: string, text: string) =>
  retried(
    Effect.flatMap(client(url), (api) => api.sessions.submit({ params: { name }, payload: text })),
  );

export const status = (url: string, name: string) =>
  retried(Effect.flatMap(client(url), (api) => api.sessions.status({ params: { name } })));

export const abort = (url: string, name: string) =>
  retried(Effect.flatMap(client(url), (api) => api.sessions.abort({ params: { name } })));

/** Deletes the Session. Not retried: a repeated call would answer for the empty Session it made. */
export const destroySession = (url: string, name: string) =>
  Effect.flatMap(client(url), (api) => api.sessions.destroy({ params: { name } })).pipe(
    Effect.orDie,
  );

/** Resets the object; its own failure (the reset cuts the call) is expected. */
export const crash = (url: string, name: string) =>
  Effect.flatMap(client(url), (api) => api.sessions.crash({ params: { name } })).pipe(
    Effect.ignore,
  );

/** Polls the status every `every`, at most `times` times, until `done`. */
export const eventually = (
  url: string,
  name: string,
  done: (current: SessionStatus) => boolean,
  options: { readonly times?: number; readonly every?: Duration.Input } = {},
) =>
  status(url, name).pipe(
    Effect.repeat({
      schedule: Schedule.spaced(options.every ?? "1 second"),
      until: done,
      times: options.times ?? 120,
    }),
  );
