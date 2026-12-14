/**
 * The support app's own Cloudflare resource. The shop's (`ShopDb`, `PaymentsDb`, `Settings`) are in
 * `@effect-durable-harness/example-shop/infra`. Services bind them in their Layers, at init, so Alchemy sees each
 * binding when it plans the Worker that hosts the objects.
 */
import * as Cloudflare from "@alchemy.run/cloudflare";

/** Socket tokens, issued by the API and checked by the session socket's `accept`. */
export const CustomerTokens = Cloudflare.KV.Namespace("CustomerTokens");
