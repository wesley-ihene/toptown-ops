#!/usr/bin/env node
/**
 * Backfill Quality Clothing invoice 15337, which was registered before the
 * centre allocation and quantity fields existed.
 *
 * Sets: centre = Lae Centre, invoice total K31,350.00, and per line the
 * quantity ordered/supplied and the extended amount as printed on the document.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/backfill-15337.mjs            # dry run
 *   node scripts/backfill-15337.mjs --apply
 *   sudo systemctl start taop-bale
 *
 * Does not touch prices — those were already corrected to per-kg.
 */
import { PGlite } from "@electric-sql/pglite";

const apply = process.argv.includes("--apply");

// Straight off the supplier's document.
const INVOICE_NUMBER = "15337";
const INVOICE_TOTAL = 31350.0;
const CENTRE_CODE = "LAE";
const LINES = {
  BUREFLEC: { ordered: 2, supplied: 2, lineTotal: 1200.0 },
  BUWARMY: { ordered: 4, supplied: 4, lineTotal: 4000.0 },
  BUMSHIT40: { ordered: 2, supplied: 2, lineTotal: 2900.0 },
  BUMIX45: { ordered: 30, supplied: 30, lineTotal: 23250.0 },
};

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

const fail = async (m) => {
  console.error(m);
  await pg.close();
  process.exit(1);
};

const inv = await pg.query(`select id from invoices where invoice_number = $1`, [INVOICE_NUMBER]);
if (!inv.rows.length) await fail(`Invoice ${INVOICE_NUMBER} not found.`);
if (inv.rows.length > 1) await fail(`More than one invoice numbered ${INVOICE_NUMBER}.`);
const invoiceId = inv.rows[0].id;

const centre = await pg.query(`select id, name from centres where code = $1`, [CENTRE_CODE]);
if (!centre.rows.length) await fail(`Centre ${CENTRE_CODE} not found — is migration 0004 applied?`);

const lines = await pg.query(
  `select id, item_code, bale_weight_kg from invoice_lines where invoice_id = $1 order by item_code`,
  [invoiceId],
);

const sum = Object.values(LINES).reduce((a, l) => a + l.lineTotal, 0);
console.log(`Invoice ${INVOICE_NUMBER} (id=${invoiceId}) -> ${centre.rows[0].name}`);
console.log(`Line totals sum to K${sum.toFixed(2)} against document total K${INVOICE_TOTAL.toFixed(2)} — ${
  Math.abs(sum - INVOICE_TOTAL) < 0.01 ? "reconciles" : "MISMATCH"
}\n`);

const plan = [];
for (const l of lines.rows) {
  const spec = LINES[l.item_code.toUpperCase()];
  if (!spec) {
    console.log(`  ${l.item_code}: no figures supplied — skipped`);
    continue;
  }
  plan.push({ id: l.id, item: l.item_code, ...spec });
  console.log(
    `  ${l.item_code.padEnd(12)} ordered ${String(spec.ordered).padStart(3)}  ` +
      `supplied ${String(spec.supplied).padStart(3)}  ` +
      `line total K${spec.lineTotal.toFixed(2).padStart(10)}  ` +
      `(${Number(l.bale_weight_kg)} kg each)`,
  );
}

if (!plan.length) await fail("\nNothing to backfill.");
if (!apply) {
  console.log("\nDRY RUN — nothing written. Re-run with --apply.");
  await pg.close();
  process.exit(0);
}

await pg.query(`update invoices set centre_id = $1, invoice_total = $2 where id = $3`, [
  centre.rows[0].id,
  INVOICE_TOTAL,
  invoiceId,
]);
for (const p of plan) {
  await pg.query(
    `update invoice_lines
        set quantity_ordered = $1, quantity_supplied = $2, line_total = $3
      where id = $4`,
    [p.ordered, p.supplied, p.lineTotal, p.id],
  );
}

await pg
  .query(
    `insert into audit_log (entity_type, entity_id, action, actor_name, details)
     values ('invoice', $1, 'backfilled', 'backfill-15337 script', $2)`,
    [
      String(invoiceId),
      JSON.stringify({
        centre: CENTRE_CODE,
        invoice_total: INVOICE_TOTAL,
        lines: plan.map((p) => ({ item: p.item, ordered: p.ordered, supplied: p.supplied })),
      }),
    ],
  )
  .catch((e) => console.warn(`  (audit row not written: ${e.message})`));

console.log(`\nBackfilled invoice header and ${plan.length} line(s).`);
await pg.close();
