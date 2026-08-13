#!/usr/bin/env node
/**
 * Convert invoice-line prices that were entered PER BALE into PER KG.
 *
 * The app stores cost as a rate per kilogram: calculateGp() computes
 *   costTotal = unit_cost * weight_kg
 * so a line entered as "K775" on a 45 kg bale is read as K775/kg = K34,875
 * per bale. This script divides normal_price, discounted_price and unit_cost
 * by that line's own bale_weight_kg, which is exactly the per-bale -> per-kg
 * conversion.
 *
 * The service MUST be stopped while this runs (embedded single-process DB):
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/fix-invoice-units.mjs 15337            # dry run, shows changes
 *   node scripts/fix-invoice-units.mjs 15337 --apply    # writes them
 *   sudo systemctl start taop-bale
 *
 * Refuses to touch any line that a bale already references — an approved or
 * released bale's GP must never be restated underneath it.
 */
import { PGlite } from "@electric-sql/pglite";

const invoiceNumber = process.argv[2];
const apply = process.argv.includes("--apply");

if (!invoiceNumber) {
  console.error("Usage: node scripts/fix-invoice-units.mjs <invoice-number> [--apply]");
  process.exit(1);
}

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

const fail = async (msg) => {
  console.error(msg);
  await pg.close();
  process.exit(1);
};

const inv = await pg.query(
  `select i.id, i.invoice_number, s.name as supplier
     from invoices i join suppliers s on s.id = i.supplier_id
    where i.invoice_number = $1`,
  [invoiceNumber],
);
if (!inv.rows.length) await fail(`No invoice found with number ${invoiceNumber}.`);
if (inv.rows.length > 1) await fail(`Multiple invoices numbered ${invoiceNumber} — resolve by hand.`);

const { id: invoiceId, supplier } = inv.rows[0];
console.log(`Invoice ${invoiceNumber} (${supplier}), id=${invoiceId}\n`);

const lines = await pg.query(
  `select l.id, l.item_code, l.bale_weight_kg, l.normal_price,
          l.discounted_price, l.unit_cost, l.freight_adjustment,
          l.landed_cost_adjustment,
          (select count(*)::int from bales b where b.invoice_line_id = l.id) as bale_count
     from invoice_lines l
    where l.invoice_id = $1
    order by l.id`,
  [invoiceId],
);
if (!lines.rows.length) await fail("Invoice has no cost lines.");

const used = lines.rows.filter((l) => l.bale_count > 0);
if (used.length) {
  await fail(
    `Refusing to run — ${used.length} line(s) already have bales priced against them ` +
      `(${used.map((l) => `${l.item_code}:${l.bale_count}`).join(", ")}). ` +
      `Correcting cost under an existing bale would silently restate its GP.`,
  );
}

const num = (v) => Number(v ?? 0);
const r4 = (v) => Math.round(v * 10000) / 10000;
const plan = [];

for (const l of lines.rows) {
  const w = num(l.bale_weight_kg);
  if (!(w > 0)) {
    console.log(`  ${l.item_code}: SKIPPED — no bale weight on this line, cannot convert.`);
    continue;
  }
  const before = num(l.discounted_price);
  const next = {
    normal: r4(num(l.normal_price) / w),
    discounted: r4(before / w),
  };
  // unit_cost is the derived figure the app reads: discounted + freight + landed.
  next.unitCost = r4(next.discounted + num(l.freight_adjustment) + num(l.landed_cost_adjustment));
  plan.push({ id: l.id, item: l.item_code, w, before, next });

  console.log(
    `  ${l.item_code.padEnd(12)} ${String(w).padStart(6)} kg   ` +
      `K${before.toFixed(2).padStart(10)} /kg  ->  K${next.discounted.toFixed(4).padStart(10)} /kg   ` +
      `(cost per bale: K${(before * w).toFixed(2)}  ->  K${(next.unitCost * w).toFixed(2)})`,
  );
}

if (!plan.length) await fail("\nNothing to convert.");

if (!apply) {
  console.log(`\nDRY RUN — nothing written. Re-run with --apply to commit these ${plan.length} change(s).`);
  await pg.close();
  process.exit(0);
}

for (const p of plan) {
  await pg.query(
    `update invoice_lines
        set normal_price = $1, discounted_price = $2, unit_cost = $3
      where id = $4`,
    [p.next.normal, p.next.discounted, p.next.unitCost, p.id],
  );
}

await pg.query(
  `insert into audit_log (entity_type, entity_id, action, actor_name, details)
   values ('invoice', $1, 'unit_cost_corrected', 'fix-invoice-units script', $2)`,
  [
    String(invoiceId),
    JSON.stringify({
      invoice_number: invoiceNumber,
      reason: "prices were entered per bale; converted to per kg",
      lines: plan.map((p) => ({
        item: p.item,
        weight_kg: p.w,
        from_per_kg: p.before,
        to_per_kg: p.next.discounted,
      })),
    }),
  ],
).catch((e) => console.warn(`  (audit row not written: ${e.message})`));

console.log(`\nApplied ${plan.length} correction(s).`);
await pg.close();
