/**
 * The shop's Cloudflare resources. Services bind them in their Layers, at init, so Alchemy sees each binding when it
 * plans the Worker that hosts the objects. Each stack that binds them gets resources of its own.
 *
 * Alchemy reads migrations relative to the directory it deploys from: every app that uses the shop is a sibling of
 * this package under `examples/`, so `../shop/migrations` reaches them from each.
 */
import * as Cloudflare from "@alchemy.run/cloudflare";

/** The shop's orders, staff and escalations. */
export const ShopDb = Cloudflare.D1.Database("ShopDb", { migrations: "../shop/migrations/shop" });

/** The payment gateway's own ledger (a separate system: only `PaymentGateway` binds it). */
export const PaymentsDb = Cloudflare.D1.Database("PaymentsDb", {
  migrations: "../shop/migrations/payments",
});

/** Shop settings the agent reads per call, such as the refund policy. */
export const Settings = Cloudflare.KV.Namespace("Settings");
