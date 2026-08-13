#!/usr/bin/env node
/**
 * Read-only integrity sweep. Looks for duplicates and for the inconsistencies
 * that duplicates usually leave behind.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/check-duplicates.mjs
 *   sudo systemctl start taop-bale
 *
 * Writes nothing. The service must still be stopped because PGLite is a
 * single-process embedded database — a second reader while the app holds the
 * directory risks corruption.
 */
import { PGlite } from "@electric-sql/pglite";

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

let problems = 0;
let checks = 0;

async function check(label, sql, explain) {
  checks += 1;
  let rows;
  try {
    rows = (await pg.query(sql)).rows;
  } catch (e) {
    console.log(`  ?  ${label}\n       could not run: ${e.message}`);
    return;
  }
  if (!rows.length) {
    console.log(`  OK ${label}`);
    return;
  }
  problems += rows.length;
  console.log(`  !! ${label} — ${rows.length} found`);
  if (explain) console.log(`       ${explain}`);
  for (const r of rows.slice(0, 20)) console.log(`       ${JSON.stringify(r)}`);
  if (rows.length > 20) console.log(`       … and ${rows.length - 20} more`);
}

console.log("\n=== DUPLICATES ===\n");

await check(
  "Bales sharing branch + date + number",
  `select branch, process_date::text as date, bale_number, count(*)::int as n
     from bales group by branch, process_date, bale_number having count(*) > 1
     order by process_date desc`,
  "Same bale number twice at one shop on one day — the daily sequence is broken.",
);

await check(
  "Bales priced against the same stock unit",
  `select stock_unit_id, count(*)::int as n,
          string_agg(bale_number, ', ') as bales
     from bales where stock_unit_id is not null
     group by stock_unit_id having count(*) > 1`,
  "One physical bale counted as two — sales double-counted, cost single-counted.",
);

await check(
  "Duplicate stock unit numbers",
  `select unit_number, count(*)::int as n
     from stock_units group by unit_number having count(*) > 1`,
);

await check(
  "Duplicate invoices (same supplier + number)",
  `select supplier_id, invoice_number, count(*)::int as n
     from invoices group by supplier_id, invoice_number having count(*) > 1`,
  "The same supplier invoice registered twice — cost lines and stock would both double.",
);

await check(
  "Repeated invoice lines (same invoice, item, effective date)",
  `select invoice_id, item_code, effective_date::text as eff, count(*)::int as n
     from invoice_lines
     group by invoice_id, item_code, effective_date having count(*) > 1`,
  "May be legitimate (two weights of one item) — check the weights differ.",
);

await check(
  "Bales released more than once",
  // Group by bale ID, not bale number: numbers repeat per shop per day, so
  // grouping by number reports separate bales as one duplicate.
  `select r.bale_id, b.bale_number, b.branch, b.process_date::text as date,
          count(*)::int as n, string_agg(r.released_at::text, ' | ') as times
     from releases r join bales b on b.id = r.bale_id
     group by r.bale_id, b.bale_number, b.branch, b.process_date
     having count(*) > 1`,
  "Released twice means the ops pipeline counted the sales twice.",
);

await check(
  "Duplicate active profiles for one email",
  `select email, count(*)::int as n from app_profiles
     where active group by email having count(*) > 1`,
);

await check(
  "Duplicate auth users for one email",
  `select email, count(*)::int as n from "user" group by email having count(*) > 1`,
);

await check(
  "Stock units transferred more than once to the same shop",
  `select stock_unit_id, to_branch_id, count(*)::int as n
     from stock_transfers group by stock_unit_id, to_branch_id having count(*) > 1`,
  "Freight may have been added twice to those bales.",
);

console.log("\n=== CONSISTENCY ===\n");

await check(
  "Stock received beyond what the invoice says was supplied",
  `select i.invoice_number, l.item_code,
          l.quantity_supplied::text as supplied,
          count(u.id)::int as received
     from invoice_lines l
     join invoices i on i.id = l.invoice_id
     left join stock_units u on u.invoice_line_id = l.id
     where l.quantity_supplied is not null
     group by i.invoice_number, l.item_code, l.quantity_supplied
     having count(u.id) > l.quantity_supplied`,
);

await check(
  "Units marked consumed with no bale referencing them",
  `select u.unit_number, u.status
     from stock_units u
     left join bales b on b.stock_unit_id = u.id
     where u.status = 'consumed' and b.id is null`,
  "Stock written off the shelf but nothing priced — likely a corrective script.",
);

await check(
  "Bales linked to a unit that is not marked consumed",
  `select b.bale_number, u.unit_number, u.status
     from bales b join stock_units u on u.id = b.stock_unit_id
     where u.status <> 'consumed'`,
  "The unit is still shown as available although a bale was priced from it.",
);

await check(
  "Bales whose branch differs from their stock unit's shop",
  `select b.bale_number, b.branch, br.name as unit_branch
     from bales b
     join stock_units u on u.id = b.stock_unit_id
     join branches br on br.id = u.branch_id
     where b.branch <> br.name`,
);

await check(
  "Invoice line totals that do not match the invoice total",
  `select i.invoice_number, i.invoice_total::text as document_total,
          sum(l.line_total)::text as lines_total
     from invoices i join invoice_lines l on l.invoice_id = i.id
     where i.invoice_total is not null and l.line_total is not null
     group by i.invoice_number, i.invoice_total
     having abs(sum(l.line_total) - i.invoice_total) > 0.01`,
);

await check(
  "More than one current version flagged on a bale",
  // Per bale ID — approveBale clears the flag for the whole bale_id before
  // setting it, so the invariant is one flagged version per bale, not per number.
  `select v.bale_id, b.bale_number, b.branch, b.process_date::text as date,
          count(*)::int as n
     from bale_versions v join bales b on b.id = v.bale_id
     where v.is_latest_approved
     group by v.bale_id, b.bale_number, b.branch, b.process_date
     having count(*) > 1`,
);

console.log("\n=== BALE REGISTER ===\n");
try {
  const rows = (await pg.query(
    `select b.id, b.bale_number, b.branch, b.process_date::text as date, b.item_code,
            b.status, count(r.id)::int as releases
       from bales b left join releases r on r.bale_id = b.id
       group by b.id, b.bale_number, b.branch, b.process_date, b.item_code, b.status
       order by b.branch, b.process_date, b.bale_number`,
  )).rows;
  for (const r of rows) {
    console.log(
      `  #${String(r.bale_number).padEnd(4)} ${String(r.branch).padEnd(22)} ${r.date}  ` +
        `${String(r.item_code).padEnd(11)} ${String(r.status).padEnd(10)} releases=${r.releases}`,
    );
  }
} catch (e) {
  console.log(`  could not list bales: ${e.message}`);
}

console.log("\n=== POSITION ===\n");
for (const [label, q] of [
  ["Bales", "select count(*)::int as n from bales"],
  ["Invoices", "select count(*)::int as n from invoices"],
  [
    "Stock by status",
    "select status, count(*)::int as n, sum(weight_kg)::text as kg from stock_units group by status order by status",
  ],
  ["Transfers", "select count(*)::int as n from stock_transfers"],
  ["Releases", "select count(*)::int as n from releases"],
]) {
  try {
    console.log(`  ${label}: ${JSON.stringify((await pg.query(q)).rows)}`);
  } catch (e) {
    console.log(`  ${label}: could not read (${e.message})`);
  }
}

console.log(
  problems === 0
    ? `\nClean — ${checks} checks, no duplicates or inconsistencies found.\n`
    : `\n${problems} row(s) flagged across ${checks} checks. Nothing was changed — send me the output.\n`,
);

await pg.close();
