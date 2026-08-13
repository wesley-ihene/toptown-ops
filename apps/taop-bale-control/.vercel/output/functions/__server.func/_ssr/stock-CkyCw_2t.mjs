import { i as createServerFn } from "./ssr.mjs";
import { t as authMiddleware } from "./middleware-CBM2NVur.mjs";
import { N as createSsrRpc } from "./card-BCChUMM2.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/stock-CkyCw_2t.js
/**
* Inventory centres and the stock layer that sits in front of bale pricing.
*
*   invoice (allocated to a CENTRE)
*     -> stock units received into that centre
*       -> transferred to a SHOP, capturing the inland freight actually paid
*         -> priced into a bale, which inherits that freight as cost
*
* Kept in its own module so the existing pricing/approval/release path in
* server.ts stays untouched.
*/
var listCentres = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("3fd16b8932eaf03da138867d4749770912e6c5f8741a23ff30f93e9386b11f47"));
var listBranchesWithCentre = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("95dc78c194096f9bb1070ff3b24cd11d242e0dd0a6535a093a45c30a263b098a"));
/** Stock sitting at a centre, not yet sent to a shop. */
var listCentreStock = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("e109226ea64b8549310cdbb8c4d65b4184e88e7bf04c1c390b95620b1e4eec03"));
/** Individual units available to transfer out of a centre. */
var listCentreUnits = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("1dc571b30747e50869ad683e27d5108ffb1a1452006e522e2efdc627ec2f7270"));
/** Stock that has landed at a shop and is waiting to be priced. */
var listShopStock = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("7e1a70458d2e7c807d501a1ba32c6cdc30785b10dad669556208ba9b7de75907"));
/**
* What a pricing clerk at a given shop can price, for the Process Bale
* dropdown. Every entry carries the item code, the supplier's description,
* the bale weight and the invoice cost line — so choosing one fills in all
* four fields instead of the clerk typing them and risking a mismatch.
*
* Lines with stock waiting at that shop come first. Lines with none are still
* listed (marked 0 available) because pricing must never be blocked by
* inventory bookkeeping being behind.
*/
var listPricingOptions = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("410e6c14b18e6304bfe616973f560f3c3be07b6e26d1c1f588dafcd520afdfdc"));
/**
* The next bale number in the day's sequence for a shop. Bale numbers restart
* each day at each branch, so this reads only that branch's bales for that
* date. Non-numeric numbers (if anyone has used a letter) are ignored rather
* than crashing the sequence.
*/
var nextBaleNumber = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("c0ee26f327a606fe6f0ddcbe33f47d27a9bb5b5b03824c0da6eae5731248cce1"));
var listTransfers = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("78b6b3c9996b6eb2e0689231422479f8f211f631aa78c9a1273243e6e17d2b31"));
/**
* Book physical bales into a centre against an invoice line. One row per
* bale, so each can be tracked, transferred and priced individually.
*/
var receiveStock = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("af34063e27146800f0bb77bb9a9a269855cb5af51711b49694f214935ef7e7b9"));
/**
* Move units from their centre to a shop, recording the inland freight that
* movement actually cost. Freight is spread across the transferred weight and
* carried on each unit, so a Goroka bale ends up costing more than a Lae bale
* off the very same invoice line — which is the truth.
*/
var transferStock = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("55b45305e09800d645263dd3a76c9563238bd3a69eacf6b11f1481ff3843fa91"));
//#endregion
export { listPricingOptions as a, nextBaleNumber as c, listCentres as i, receiveStock as l, listCentreStock as n, listShopStock as o, listCentreUnits as r, listTransfers as s, listBranchesWithCentre as t, transferStock as u };
