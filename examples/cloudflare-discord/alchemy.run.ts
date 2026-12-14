/**
 * The Discord example: an agent you talk to in Discord, over the Gateway, with the shop's support tools.
 *
 * - `Api` (`src/server/`): the bot's Worker, which hosts the `Gateway` Durable Object (the WebSocket to Discord) and
 *   the `Channel` objects, one per Discord channel, thread or DM. It binds the shop's D1 database and settings
 *   (`@effect-durable-harness/example-shop`) and the bot's own KV namespace.
 * - `PaymentGateway`: the shop's payment API, a second Worker with its own D1 database.
 *
 * Run it under Doppler, which provides the Discord credentials and the Gemini key, then open the socket once:
 * `doppler run -- bunx alchemy deploy --stage <stage>`, then `curl -X POST <api>/gateway/connect`.
 * The tests deploy `test/alchemy.run.ts` instead, which adds a fake Discord API.
 */
import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import PaymentGatewayLive, {
  PaymentGateway,
} from "@effect-durable-harness/example-shop/PaymentGateway";
import * as Effect from "effect/Effect";
import Api from "./src/server/Api.ts";

export default Alchemy.Stack(
  "DurableDiscord",
  {
    providers: Cloudflare.providers(),
    state: Alchemy.localState(),
  },
  Effect.gen(function* () {
    const api = yield* Api;
    const gateway = yield* PaymentGateway;
    return { api: api.url.as<string>(), payments: gateway.url.as<string>() };
  }).pipe(Effect.provide(PaymentGatewayLive)),
);
