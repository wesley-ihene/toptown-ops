#!/usr/bin/env node
/**
 * Void a bale that should not exist — a practice entry, a mistyped number, or
 * a double entry — and put its stock unit back on the shelf.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/void-bale.mjs --list                 # ids and numbers
 *   node scripts/void-bale.mjs --id 7                 # dry run
 *   node scripts/void-bale.mjs --id 7 --apply
 *   node scripts/void-bale.mjs --id 7,8,9 --apply     # several at once
 *   node scripts/void-bale.mjs --all --force --apply  # clear every bale
 *   sudo systemctl start taop-bale
 *
 * Refuses to touch a RELEASED bale unless --force is given. A released bale's
 * figures normally reach the ops pipeline, and deleting one there would leave
 * the published record disagreeing with the database. Use --force only when
 * you have confirmed nothing was published (no files under
 * TAOP_STRUCTURED_ROOT) — it deletes the release rows as well.
 *
 * The bale and its versions are removed outright rather than flagged, because
 * these are entries that should never have existed — keeping them would leave
 * the daily sequence unreadable. A record of the void is written to the audit
 * log, including the figures, so the deletion itself is traceable.
 */
import { PGlite } from "@electric-sql/pglite";

const args = process.argv.slice(2);
const apply = args.includes("--apply");
const list = args.includes("--list");
const all = args.includes("--all");
const force = args.includes("--force");
const idArg = args[args.indexOf("--id") + 1];

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

const done = async (code = 0) => {
  await pg.close();
  process.exit(code);
};

if (list || (!args.includes("--id") && !all)) {
  const rows = (
    await pg.query(
      `select b.id, b.bale_number, b.branch, b.process_date::text as date,
              b.item_code, b.status, b.pricer_name,
              u.unit_number,
              count(r.id)::int as releases
         from bales b
         left join releases r on r.bale_id = b.id
         left join stock_units u on u.id = b.stock_unit_id
         group by b.id, b.bale_number, b.branch, b.process_date, b.item_code,
                  b.status, b.pricer_name, u.unit_number
         order by b.branch, b.process_date, b.id`,
    )
  ).rows;
  console.log("\n  id  number   branch                  date        item        status      unit                   released");
  for (const r of rows) {
    console.log(
      `  ${String(r.id).padStart(3)}  ${String(r.bale_number).padEnd(8)} ` +
        `${String(r.branch).padEnd(22)} ${r.date}  ${String(r.item_code).padEnd(11)} ` +
        `${String(r.status).padEnd(11)} ${String(r.unit_number ?? "—").padEnd(22)} ` +
        `${r.releases > 0 ? "YES — cannot void" : "no"}`,
    );
  }
  console.log("\n  Void with: node scripts/void-bale.mjs --id <id>[,<id>...] [--apply]\n");
  await done();
}

let ids;
if (all) {
  ids = (await pg.query(`select id from bales order by id`)).rows.map((r) => r.id);
  console.log(`  --all: ${ids.length} bale(s) selected\n`);
} else {
  ids = String(idArg || "")
    .split(",")
    .map((x) => parseInt(x.trim(), 10))
    .filter(Number.isFinite);
}
if (!ids.length) {
  console.error("Give at least one numeric bale id: --id 7  or  --id 7,8,9");
  await done(1);
}

const plan = [];
for (const id of ids) {
  const rows = (
    await pg.query(
      `select b.id, b.bale_number, b.branch, b.process_date::text as date,
              b.item_code, b.status, b.stock_unit_id,
              u.unit_number, u.status as unit_status,
              (select count(*)::int from releases r where r.bale_id = b.id) as releases,
              (select count(*)::int from bale_versions v where v.bale_id = b.id) as versions,
              (select max(total_sales)::text from bale_versions v where v.bale_id = b.id) as sales
         from bales b
         left join stock_units u on u.id = b.stock_unit_id
        where b.id = $1`,
      [id],
    )
  ).rows;
  if (!rows.length) {
    console.error(`  !! no bale with id ${id} — nothing done`);
    await done(1);
  }
  const b = rows[0];
  if (b.releases > 0 && !force) {
    console.error(
      `  !! bale ${b.bale_number} (id ${id}) has been RELEASED — refusing.\n` +
        `     Its figures may have gone to the ops pipeline. If you have confirmed nothing\n` +
        `     was published, re-run with --force to delete the release rows too.`,
    );
    await done(1);
  }
  plan.push(b);
  console.log(
    `  void #${b.bale_number} (id ${id}) · ${b.branch} · ${b.date} · ${b.item_code} · ` +
      `${b.status} · sales ${b.sales ?? "—"} · ${b.versions} version(s)`,
  );
  console.log(
    `        stock: ${b.unit_number ? `${b.unit_number} returned to the shelf` : "no unit linked"}` +
      (b.releases > 0 ? `  · ${b.releases} RELEASE ROW(S) WILL ALSO BE DELETED` : ""),
  );
}

if (!apply) {
  console.log(`\nDRY RUN — nothing written. Re-run with --apply to void ${plan.length} bale(s).`);
  await done();
}

for (const b of plan) {
  if (b.stock_unit_id) {
    await pg.query(`update stock_units set status = 'at_shop' where id = $1`, [b.stock_unit_id]);
  }
  await pg
    .query(
      `insert into audit_log (entity_type, entity_id, action, actor_name, details)
       values ('bale', $1, 'voided', 'void-bale script', $2)`,
      [
        String(b.id),
        JSON.stringify({
          bale_number: b.bale_number,
          branch: b.branch,
          process_date: b.date,
          item_code: b.item_code,
          status: b.status,
          sales: b.sales,
          stock_unit_returned: b.unit_number ?? null,
          releases_deleted: b.releases,
          reason: "voided as an erroneous or practice entry",
        }),
      ],
    )
    .catch((e) => console.warn(`  (audit row not written: ${e.message})`));

  // Releases reference the bale and its version, so they go first.
  if (b.releases > 0) {
    await pg.query(`delete from releases where bale_id = $1`, [b.id]);
  }
  await pg.query(`delete from bale_versions where bale_id = $1`, [b.id]);
  await pg.query(`delete from bales where id = $1`, [b.id]);
  console.log(`  voided #${b.bale_number} (id ${b.id})`);
}

const left = (await pg.query(`select count(*)::int as n from bales`)).rows[0].n;
const stock = (
  await pg.query(
    `select status, count(*)::int as n, sum(weight_kg)::text as kg
       from stock_units group by status order by status`,
  )
).rows;
console.log(`\nVoided ${plan.length}. Bales remaining: ${left}`);
console.log(`Stock now: ${JSON.stringify(stock)}`);
await pg.close();
