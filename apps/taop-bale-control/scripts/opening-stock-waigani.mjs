#!/usr/bin/env node
/**
 * Bring pre-existing warehouse stock into an inventory centre.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/opening-stock.mjs            # dry run — shows exactly what it would write
 *   node scripts/opening-stock.mjs --apply
 *   sudo systemctl start taop-bale
 *
 * WHY THIS EXISTS
 * ---------------
 * The app's model is: supplier invoice -> centre -> stock units -> transfer to
 * a shop -> priced into a bale. Stock units must hang off an invoice line,
 * because that line is what carries the cost per kilogram, what the pricing
 * clerk picks from the "Item to price" dropdown, and what FIFO consumption
 * looks up when a bale is priced.
 *
 * Stock that was already sitting in Main Stock before the app went live has no
 * supplier invoice. Rather than invent a fake supplier document — which would
 * put a lie in the audit trail and make reconciliation against real supplier
 * paperwork impossible — this script records an explicit OPENING BALANCE:
 * a distinct supplier ("Opening Balance"), an invoice number prefixed OPEN-,
 * and an evidence note saying where the figures came from. Anyone reading the
 * invoice list can tell at a glance which rows are purchases and which are
 * opening stock.
 *
 * WHAT IT DOES NOT DO
 * -------------------
 * It does not transfer anything to a shop. Do that in the app under Stock &
 * Transfers, so the movement is recorded against the person who actually
 * dispatched it and carries that movement's freight.
 *
 * COSTS ARE PER KILOGRAM. A K464.00 bale weighing 40 kg is 11.6000, not
 * 464.00. Getting this wrong overstates cost by the bale weight — it happened
 * on the first real invoice; see scripts/fix-invoice-units.mjs.
 */
import { PGlite } from "@electric-sql/pglite";

// ---------------------------------------------------------------------------
// CONFIGURATION — edit this block, then dry run.
// ---------------------------------------------------------------------------

const CONFIG = {
  centreCode: "POM",              // Waigani is served by Port Moresby Centre
  invoiceNumber: "OPEN-POM-2026-08-12",
  invoiceDate: "2026-08-12",
  evidenceNote:
    "Opening balance. TTC POM Waigani -> TAOP stock transfer at cost, 12 August 2026 " +
    "(FINAL list). PNG 8 load list, USD converted at USD1 = K4.10. Covers the 99 PNG 8 " +
    "bales only; the 4 Indian bales (OSH, MCSH, M6PKP) are excluded pending bale weights, " +
    "and MCSH also pending a confirmed cost.",
  gstStatus: "inclusive",         // display only — not used in any calculation
  effectiveDate: "2026-08-12",

  // costPerBale is USD from the PNG 8 load list x 4.10, as shown on the transfer
  // document. Weights are the package sizes carried in the item names, which
  // match the Package KG column of the first version of the sheet exactly.
  items: [
    { code: "ARMYMIX40", description: "Army Mix 40kg", weightKg: 40, qty: 7, costPerBale: 492.0 },
    { code: "BABYBLANKET40", description: "Baby BB Blanket 40kg", weightKg: 40, qty: 1, costPerBale: 246.0 },
    { code: "BEDCOVER40", description: "Bed Cover 40kg", weightKg: 40, qty: 1, costPerBale: 307.5 },
    { code: "BRA40", description: "Bra 40kg", weightKg: 40, qty: 1, costPerBale: 656.0 },
    { code: "BFMOMJEANS40", description: "Boyfriend/Mom Jean Pants 40kg", weightKg: 40, qty: 3, costPerBale: 410.0 },
    { code: "CROPTOP40", description: "Crop Top 40kg", weightKg: 40, qty: 1, costPerBale: 492.0 },
    { code: "GIRLDRESS40", description: "Girl Dress 40kg", weightKg: 40, qty: 2, costPerBale: 492.0 },
    { code: "HHRSMALL40", description: "HHR Small Pieces 40kg", weightKg: 40, qty: 3, costPerBale: 205.0 },
    { code: "LDFASHJEANS40", description: "Ladies Fashion Jeans 40kg", weightKg: 40, qty: 4, costPerBale: 287.0 },
    { code: "LDMIXPANTS80", description: "Ladies Mix Pants (200 pcs) 80kg", weightKg: 80, qty: 4, costPerBale: 328.0 },
    { code: "LDPOLYBLOUSE40", description: "Ladies Poly Silk Blouse LS/SS 40kg", weightKg: 40, qty: 1, costPerBale: 492.0 },
    { code: "LDSKINNYJEANS40", description: "Ladies Skinny Jeans (100 pcs) 40kg", weightKg: 40, qty: 9, costPerBale: 451.0 },
    { code: "LDSPORTLEG40", description: "Ladies Sports Leggings 40kg", weightKg: 40, qty: 5, costPerBale: 492.0 },
    { code: "LDSPORTLEG34-40", description: "Ladies Sports Leggings 3/4 40kg", weightKg: 40, qty: 2, costPerBale: 471.5 },
    { code: "LDTEREGOL40", description: "Ladies Teregol Dress 40kg", weightKg: 40, qty: 5, costPerBale: 328.0 },
    { code: "LDUNDERWEAR40", description: "Ladies Underwear 40kg", weightKg: 40, qty: 1, costPerBale: 574.0 },
    { code: "MENCOTSHIRT2-40", description: "Men Cotton Shirt LS/SS #2 40kg", weightKg: 40, qty: 1, costPerBale: 348.5 },
    { code: "MENCOTSHIRTXL40", description: "Men Cotton Shirt XL 40kg", weightKg: 40, qty: 2, costPerBale: 328.0 },
    { code: "MENSHORTSXL40", description: "Men Shorts XL 40kg", weightKg: 40, qty: 12, costPerBale: 328.0 },
    { code: "MENTSHIRTBIG40", description: "Men T-Shirt SS Big Size 40kg", weightKg: 40, qty: 2, costPerBale: 287.0 },
    { code: "SHOPBAGCOTTON40", description: "Shopping Bags Cotton 40kg", weightKg: 40, qty: 2, costPerBale: 205.0 },
    { code: "SOFTTOYSCR10", description: "Soft Toys Cream 10kg", weightKg: 10, qty: 2, costPerBale: 164.0 },
    { code: "SPORTSBRA40", description: "Sports Bra 40kg", weightKg: 40, qty: 1, costPerBale: 554.32 },
    { code: "LONGDRESSCR30", description: "Long Dress Cream 30kg", weightKg: 30, qty: 6, costPerBale: 922.5 },
    { code: "MINIDRESSCR30", description: "Mini Dress Cream 30kg", weightKg: 30, qty: 2, costPerBale: 615.0 },
    { code: "SPORTLEGCR30", description: "Sports Leggings Cream 30kg", weightKg: 30, qty: 4, costPerBale: 738.0 },
    { code: "LONGJUMPSUITCR30", description: "Long Jumpsuit Cream 30kg", weightKg: 30, qty: 4, costPerBale: 984.0 },
    { code: "PREMDRESSCR30", description: "Premium Dress Cream 30kg", weightKg: 30, qty: 4, costPerBale: 738.0 },
    { code: "PARTYDRESSCR30", description: "Party Dress Cream 30kg", weightKg: 30, qty: 3, costPerBale: 861.0 },
    { code: "LDFASHBLOUSECR30", description: "Ladies Fashion Blouse Cream 30kg", weightKg: 30, qty: 1, costPerBale: 861.0 },
    { code: "LDFASHBLOUSEXLCR30", description: "Ladies Fashion Blouse XL Cream 30kg", weightKg: 30, qty: 1, costPerBale: 861.0 },
    { code: "SILKNIGHTDRESSCR30", description: "Silk Night Dress Cream 30kg", weightKg: 30, qty: 2, costPerBale: 738.0 },
  ],

  expectedTotal: 49795.32,
};

const SUPPLIER = { name: "Opening Balance", code: "OPENING" };

// ---------------------------------------------------------------------------

const apply = process.argv.includes("--apply");
const money = (n) => n.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const round4 = (n) => Math.round(n * 10000) / 10000;
const round2 = (n) => Math.round(n * 100) / 100;

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

async function fail(msg) {
  console.error(`\n${msg}\n`);
  await pg.close();
  process.exit(1);
}

// --- validate the configuration before touching anything -------------------

if (!CONFIG.items.length) await fail("No items configured.");
for (const it of CONFIG.items) {
  if (!it.code || !/^[A-Z0-9-]+$/.test(it.code)) await fail(`Bad item code: ${it.code}`);
  if (!(it.weightKg > 0)) await fail(`${it.code}: weight must be greater than zero.`);
  if (!Number.isInteger(it.qty) || it.qty < 1) await fail(`${it.code}: quantity must be a whole number of bales.`);
  if (!(it.costPerBale > 0)) await fail(`${it.code}: cost must be greater than zero.`);
}

const lines = CONFIG.items.map((it) => {
  const costPerKg = round4(it.costPerBale / it.weightKg);
  return { ...it, costPerKg, lineTotal: round2(it.costPerBale * it.qty), lineWeight: it.weightKg * it.qty };
});

const totalValue = round2(lines.reduce((s, l) => s + l.lineTotal, 0));
const totalWeight = lines.reduce((s, l) => s + l.lineWeight, 0);
const totalQty = lines.reduce((s, l) => s + l.qty, 0);

console.log(`\n=== OPENING STOCK — ${CONFIG.invoiceNumber} ===\n`);
console.log(
  `  ${"code".padEnd(11)}${"description".padEnd(23)}${"kg".padStart(5)}` +
    `${"qty".padStart(5)}${"per bale".padStart(12)}${"PER KG".padStart(11)}${"line".padStart(13)}`,
);
for (const l of lines) {
  console.log(
    `  ${l.code.padEnd(11)}${l.description.padEnd(23)}${String(l.weightKg).padStart(5)}` +
      `${String(l.qty).padStart(5)}${money(l.costPerBale).padStart(12)}` +
      `${l.costPerKg.toFixed(4).padStart(11)}${money(l.lineTotal).padStart(13)}`,
  );
}
console.log(
  `  ${"TOTAL".padEnd(34)}${String(totalWeight).padStart(5)}` +
    `${String(totalQty).padStart(5)}${"".padStart(12)}${"".padStart(11)}${money(totalValue).padStart(13)}`,
);

if (Math.abs(totalValue - CONFIG.expectedTotal) > 0.005) {
  await fail(
    `RECONCILIATION FAILED: lines total K${money(totalValue)} but the document says ` +
      `K${money(CONFIG.expectedTotal)} (out by K${money(Math.abs(totalValue - CONFIG.expectedTotal))}). ` +
      `Nothing written — fix the figures and run again.`,
  );
}
console.log(`\n  Reconciles to the document total of K${money(CONFIG.expectedTotal)}.`);

// --- check the target centre and guard against a second run ----------------

const centre = (
  await pg.query(`select id, name, code from centres where code = $1 and active`, [CONFIG.centreCode])
).rows[0];
if (!centre) await fail(`No active centre with code "${CONFIG.centreCode}".`);
console.log(`  Centre: ${centre.name} (${centre.code})`);

const clash = (
  await pg.query(
    `select i.id from invoices i join suppliers s on s.id = i.supplier_id
      where i.invoice_number = $1 and s.code = $2`,
    [CONFIG.invoiceNumber, SUPPLIER.code],
  )
).rows[0];
if (clash) {
  await fail(
    `${CONFIG.invoiceNumber} already exists (invoice id ${clash.id}). ` +
      `This script is not idempotent — running it twice would double the stock. ` +
      `Change invoiceNumber, or remove the existing one first.`,
  );
}

// Filtered in JS rather than with `= any($1)`, which I have no way to test here.
const codes = new Set(CONFIG.items.map((i) => i.code));
const seen = (await pg.query(`select distinct item_code from invoice_lines`)).rows
  .map((r) => r.item_code)
  .filter((c) => codes.has(c));
if (seen.length) {
  console.log(
    `\n  NOTE: these item codes already exist on other invoices: ${seen.join(", ")}.` +
      `\n  That is fine — the clerk's dropdown lists each invoice line separately — but` +
      `\n  check the description and weight match, or the shop will see two similar entries.`,
  );
}

console.log(
  `\n  Would create: 1 invoice, ${lines.length} cost line(s), ` +
    `${totalQty} stock unit(s) at ${centre.name}, status at_centre.`,
);
console.log(`  Would NOT transfer anything to a shop — do that in the app.\n`);

if (!apply) {
  console.log("DRY RUN — nothing written. Re-run with --apply.\n");
  await pg.close();
  process.exit(0);
}

// --- write, all or nothing -------------------------------------------------

await pg.query("begin");
try {
  await pg.query(
    `insert into suppliers (name, code, notes, active)
     values ($1, $2, 'Internal — opening stock balances, not a real supplier.', true)
     on conflict (code) do nothing`,
    [SUPPLIER.name, SUPPLIER.code],
  );
  const supplierId = (await pg.query(`select id from suppliers where code = $1`, [SUPPLIER.code]))
    .rows[0].id;

  const invoiceId = (
    await pg.query(
      `insert into invoices (
         supplier_id, invoice_number, invoice_date, centre_id, evidence_note,
         invoice_total, supplier_ref, is_import, created_by
       ) values ($1, $2, $3, $4, $5, $6, 'Opening balance', false, 'opening-stock script')
       returning id`,
      [supplierId, CONFIG.invoiceNumber, CONFIG.invoiceDate, centre.id, CONFIG.evidenceNote, totalValue],
    )
  ).rows[0].id;

  let unitsCreated = 0;
  for (const l of lines) {
    const lineId = (
      await pg.query(
        `insert into invoice_lines (
           invoice_id, item_code, description, bale_weight_kg,
           normal_price, discounted_price, gst_status,
           freight_adjustment, landed_cost_adjustment, import_cost_per_kg,
           effective_date, unit_cost,
           quantity_ordered, quantity_supplied, line_total, notes
         ) values ($1,$2,$3,$4,$5,$5,$6,0,0,0,$7,$5,$8,$8,$9,$10)
         returning id`,
        [
          invoiceId, l.code, l.description, l.weightKg,
          l.costPerKg, CONFIG.gstStatus, CONFIG.effectiveDate,
          l.qty, l.lineTotal,
          `Opening balance. K${money(l.costPerBale)} per ${l.weightKg} kg bale = ${l.costPerKg.toFixed(4)}/kg.`,
        ],
      )
    ).rows[0].id;

    for (let i = 1; i <= l.qty; i += 1) {
      await pg.query(
        `insert into stock_units (
           unit_number, invoice_line_id, centre_id, weight_kg,
           freight_per_kg, status, received_by, notes
         ) values ($1, $2, $3, $4, 0, 'at_centre', 'opening-stock script', $5)`,
        [
          `${CONFIG.invoiceNumber}-${l.code}-${String(i).padStart(3, "0")}`,
          lineId, centre.id, l.weightKg,
          "Opening balance — stock held before Bale Control went live.",
        ],
      );
      unitsCreated += 1;
    }
  }

  await pg.query(
    `insert into audit_log (entity_type, entity_id, action, actor_name, details)
     values ('invoice', $1, 'opening_stock_recorded', 'opening-stock script', $2)`,
    [
      String(invoiceId),
      JSON.stringify({
        invoice_number: CONFIG.invoiceNumber,
        centre: centre.code,
        units: unitsCreated,
        total_weight_kg: totalWeight,
        total_value: totalValue,
        evidence: CONFIG.evidenceNote,
        items: lines.map((l) => ({
          code: l.code, qty: l.qty, weight_kg: l.weightKg,
          cost_per_bale: l.costPerBale, cost_per_kg: l.costPerKg,
        })),
      }),
    ],
  );

  await pg.query("commit");
  console.log(
    `Applied. Invoice ${CONFIG.invoiceNumber} (id ${invoiceId}), ` +
      `${lines.length} line(s), ${unitsCreated} unit(s) at ${centre.name}.\n` +
      `Next: transfer to the shop in the app under Stock & Transfers.\n`,
  );
} catch (e) {
  await pg.query("rollback");
  await fail(`FAILED — rolled back, nothing written: ${e.message}`);
}

await pg.close();
