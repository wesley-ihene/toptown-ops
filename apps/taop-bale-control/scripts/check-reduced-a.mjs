#!/usr/bin/env node
/**
 * Find bales where the reduced-A boxes have been used, and show which ones
 * have lost pieces and money because of it.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/check-reduced-a.mjs
 *   sudo systemctl start taop-bale
 *
 * Read-only. Writes nothing.
 *
 * THE PROBLEM
 * -----------
 * a_reduced_qty / a_reduced_value are a BREAKDOWN of the A grade, not a
 * separate grade. calculateGp() sums a + b + c only; it never adds the
 * reduced columns. So a person who enters "75 at full price, 5 reduced"
 * instead of "80 A grade, of which 5 reduced" silently drops five pieces and
 * their money out of the bale's totals — quantity, sales and therefore GP.
 *
 * The form says "Reduced A qty (of A)" and it still happened to an
 * experienced supervisor on the first recheck she ever did, so assume it has
 * happened elsewhere.
 *
 * WHAT IS FLAGGED
 * ---------------
 *   IMPOSSIBLE   the reduced count or value exceeds the A count or value.
 *                A subset cannot be bigger than the whole. Certain error.
 *
 *   DROPPED      an earlier version of the same bale had more A pieces, and
 *                the fall equals the reduced count. That is the exact
 *                signature of the mistake. Near-certain.
 *
 *   REVIEW       reduced boxes used with no earlier version to compare
 *                against. Cannot be judged from the data — ask the person
 *                who entered it how many A pieces are in the bale altogether.
 */
import { PGlite } from "@electric-sql/pglite";

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

const num = (v) => (v == null ? 0 : Number(v));
const money = (n) => n.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });

const rows = (
  await pg.query(`
    select v.bale_id, v.version, v.submitted_by,
           v.a_qty::text, v.a_value::text,
           v.a_reduced_qty::text, v.a_reduced_value::text,
           v.b_qty::text, v.c_qty::text,
           v.total_qty::text, v.total_sales::text, v.gp_pct::text,
           b.bale_number, b.branch, b.process_date::text, b.item_code, b.status
      from bale_versions v
      join bales b on b.id = v.bale_id
     order by v.bale_id, v.version
  `)
).rows;

// Previous version's A count, per bale, so a drop can be spotted.
const prevA = new Map();
const byBale = new Map();
for (const r of rows) {
  if (!byBale.has(r.bale_id)) byBale.set(r.bale_id, []);
  byBale.get(r.bale_id).push(r);
}
for (const [id, vs] of byBale) {
  for (let i = 1; i < vs.length; i += 1) prevA.set(`${id}:${vs[i].version}`, num(vs[i - 1].a_qty));
}

const used = rows.filter((r) => num(r.a_reduced_qty) > 0 || num(r.a_reduced_value) > 0);

console.log(`\n=== VERSIONS USING THE REDUCED-A BOXES ===\n`);
console.log(`  ${rows.length} version(s) in total, ${used.length} using reduced A.\n`);

if (!used.length) {
  console.log("  None. Nothing to correct.\n");
  await pg.close();
  process.exit(0);
}

let impossible = 0, dropped = 0, review = 0;
let lostQty = 0, lostValue = 0;

for (const r of used) {
  const aQty = num(r.a_qty), aVal = num(r.a_value);
  const rQty = num(r.a_reduced_qty), rVal = num(r.a_reduced_value);
  const before = prevA.get(`${r.bale_id}:${r.version}`);

  let flag = "REVIEW";
  if (rQty > aQty || rVal > aVal) flag = "IMPOSSIBLE";
  else if (before != null && before - aQty === rQty && rQty > 0) flag = "DROPPED";

  if (flag === "IMPOSSIBLE") impossible += 1;
  else if (flag === "DROPPED") dropped += 1;
  else review += 1;

  console.log(
    `  [${flag}] bale ${r.bale_id} v${r.version}  #${r.bale_number}  ${r.branch}  ` +
      `${r.process_date}  ${r.item_code}  (${r.status})`,
  );
  console.log(`      by ${r.submitted_by}`);
  console.log(
    `      A ${aQty} @ K${money(aVal)} · reduced ${rQty} @ K${money(rVal)} · ` +
      `B ${num(r.b_qty)} · C ${num(r.c_qty)}`,
  );
  console.log(
    `      recorded total ${num(r.total_qty)} pieces, K${money(num(r.total_sales))}, GP ${num(r.gp_pct).toFixed(2)}%`,
  );

  if (flag !== "REVIEW") {
    // If the reduced items were meant to sit inside A, this is what the bale
    // should read. Shown as a suggestion, never applied.
    const shouldQty = num(r.total_qty) + rQty;
    const shouldSales = num(r.total_sales) + rVal;
    lostQty += rQty;
    lostValue += rVal;
    console.log(
      `      -> should read ${shouldQty} pieces and K${money(shouldSales)} ` +
        `(missing ${rQty} pieces, K${money(rVal)})`,
    );
    if (before != null) console.log(`      -> previous version had A ${before}`);
  } else {
    console.log(`      -> no earlier version to compare. Ask how many A pieces are in the bale in total.`);
  }
  console.log();
}

console.log("=== SUMMARY ===\n");
console.log(`  IMPOSSIBLE (certain error) : ${impossible}`);
console.log(`  DROPPED    (near-certain)  : ${dropped}`);
console.log(`  REVIEW     (ask the shop)  : ${review}`);
console.log(
  `\n  Pieces missing from the flagged versions : ${lostQty}` +
    `\n  Sales value missing from them            : K${money(lostValue)}`,
);
console.log(
  `\n  Nothing has been changed. Correct a bale by submitting a fresh recheck` +
    `\n  with the full A count and the full A value, not by editing the record.\n`,
);

await pg.close();
