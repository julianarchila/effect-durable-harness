/** The bot's Worker, the shop's payment gateway and the fake Discord API, with the fake model (set by the test before it deploys). */
import * as Alchemy from "alchemy";
import * as Cloudflare from "@alchemy.run/cloudflare";
import PaymentGatewayLive, {
  PaymentGateway,
} from "@effect-durable-harness/example-shop/PaymentGateway";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import FakeDiscordLive, { FakeDiscord } from "../src/fake/FakeDiscord.ts";
import Api from "../src/server/Api.ts";

export default Alchemy.Stack(
  "DurableDiscordTest",
  {
    providers: Cloudflare.providers(),
    state: Alchemy.localState(),
  },
  Effect.gen(function* () {
    const api = yield* Api;
    const discord = yield* FakeDiscord;
    const payments = yield* PaymentGateway;
    return {
      api: api.url.as<string>(),
      discord: discord.url.as<string>(),
      payments: payments.url.as<string>(),
    };
  }).pipe(Effect.provide(Layer.mergeAll(FakeDiscordLive, PaymentGatewayLive))),
);
