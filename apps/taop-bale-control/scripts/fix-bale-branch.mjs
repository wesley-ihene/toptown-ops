#!/usr/bin/env node
/**
 * Correct the branch on a bale that was priced against the wrong shop.
 *
 * This also repairs the stock side: the unit consumed at the wrong shop is
 * returned to that shop's available stock, and an equivalent unit at the
 * correct shop is consumed in its place.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/fix-bale-branch.mjs 02 lae_malaita            # dry run
 *   node scripts/fix-bale-branch.mjs 02 lae_malaita --apply
 *   sudo systemctl start taop-bale
 *
 * The branch may be given as a slug (lae_malaita, lae_5th_street, waigani,
 * bena_road, luvalave) or as the exact display name. Prefer the slug: the
 * display names contain an en dash that is awkward to type at a prompt.
 *
 * Refuses when the bale has already been released (its figures have gone to
 * the ops pipeline), or when the two shops carry different freight rates —
 * that would change the bale's cost and GP, which is a repricing decision for
 * a supervisor to make through the recheck screen, not a silent script edit.
 */
import { PGlite } from "@electric-sql/pglite";

const [, , baleNumber, targetBranch] = process.argv;
const apply = process.argv.includes("--apply");

if (!baleNumber || !targetBranch) {
  console.error("Usage: node scripts/fix-bale-branch.mjs <bale-number> <branch-slug|\"Branch Name\"> [--apply]");
  process.exit(1);
}

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

const fail = async (m) => {
  console.error(`\n${m}`);
  await pg.close();
  process.exit(1);
};

const num = (v) => Number(v ?? 0);

const baleRows = await pg.query(
  `select id, bale_number, branch, item_code, invoice_line_id, status,
          stock_unit_id, freight_per_kg
     from bales where bale_number = $1`,
  [baleNumber],
);
if (!baleRows.rows.length) await fail(`No bale numbered ${baleNumber}.`);
if (baleRows.rows.length > 1) await fail(`More than one bale numbered ${baleNumber}.`);
const bale = baleRows.rows[0];

if (bale.status === "released") {
  await fail(
    `Bale ${baleNumber} has already been released — its figures have gone to the ops pipeline. ` +
      `Correcting the branch now would leave the published record inconsistent. Escalate instead.`,
  );
}
if (bale.branch === targetBranch) {
  await fail(`Bale ${baleNumber} is already at "${targetBranch}" — nothing to do.`);
}

// Accept either the display name or the slug. The display names contain an
// en dash, which is painful to type at a shell prompt, so `lae_malaita` works
// just as well as "Lae – Malaita Street".
const target = await pg.query(
  `select id, name from branches
    where active and (name = $1 or slug = lower($1)) limit 1`,
  [targetBranch],
);
if (!target.rows.length) {
  const all = await pg.query(`select name, slug from branches where active order by slug`);
  await fail(
    `Branch "${targetBranch}" not found. Use a slug (easiest) or the exact name:\n  ` +
      all.rows.map((r) => `${r.slug.padEnd(16)} ${r.name}`).join("\n  "),
  );
}
const targetId = target.rows[0].id;
const targetName = target.rows[0].name;

console.log(`Bale ${bale.bale_number} (${bale.item_code}), status ${bale.status}`);
console.log(`  branch: ${bale.branch}  ->  ${targetName}`);

// The unit currently consumed, if any.
let currentUnit = null;
if (bale.stock_unit_id) {
  const r = await pg.query(
    `select u.id, u.unit_number, u.branch_id, u.freight_per_kg, b.name as branch_name
       from stock_units u left join branches b on b.id = u.branch_id
      where u.id = $1`,
    [bale.stock_unit_id],
  );
  currentUnit = r.rows[0] ?? null;
}

// An equivalent unit waiting at the correct shop.
const candidate = await pg.query(
  `select id, unit_number, freight_per_kg
     from stock_units
    where status = 'at_shop' and invoice_line_id = $1 and branch_id = $2
    order by received_at asc, id asc limit 1`,
  [bale.invoice_line_id, targetId],
);
if (!candidate.rows.length) {
  await fail(
    `No ${bale.item_code} stock is waiting at ${targetName}. Transfer a unit there first, ` +
      `then re-run this.`,
  );
}
const newUnit = candidate.rows[0];

const oldFreight = num(bale.freight_per_kg);
const newFreight = num(newUnit.freight_per_kg);
if (Math.abs(oldFreight - newFreight) > 0.00005) {
  await fail(
    `Freight differs between the two shops (K${oldFreight.toFixed(4)}/kg vs ` +
      `K${newFreight.toFixed(4)}/kg). Moving the bale would change its cost and GP, which is a ` +
      `repricing decision — use the supervisor recheck screen so it lands in the audit trail as ` +
      `a new version.`,
  );
}

console.log(
  `  stock:  ${currentUnit ? `${currentUnit.unit_number} (${currentUnit.branch_name}) returned to stock` : "none consumed"}`,
);
console.log(`          ${newUnit.unit_number} consumed at ${targetName}`);
console.log(`  freight unchanged at K${newFreight.toFixed(4)}/kg — cost and GP are not affected`);

if (!apply) {
  console.log("\nDRY RUN — nothing written. Re-run with --apply.");
  await pg.close();
  process.exit(0);
}

if (currentUnit) {
  await pg.query(`update stock_units set status = 'at_shop' where id = $1`, [currentUnit.id]);
}
await pg.query(`update stock_units set status = 'consumed' where id = $1`, [newUnit.id]);
await pg.query(`update bales set branch = $1, stock_unit_id = $2, freight_per_kg = $3 where id = $4`, [
  targetName,
  newUnit.id,
  newFreight,
  bale.id,
]);

await pg
  .query(
    `insert into audit_log (entity_type, entity_id, action, actor_name, details)
     values ('bale', $1, 'branch_corrected', 'fix-bale-branch script', $2)`,
    [
      String(bale.id),
      JSON.stringify({
        bale_number: bale.bale_number,
        from_branch: bale.branch,
        to_branch: targetName,
        unit_returned: currentUnit?.unit_number ?? null,
        unit_consumed: newUnit.unit_number,
        freight_per_kg: newFreight,
        reason: "priced against the wrong shop; cost and GP unchanged",
      }),
    ],
  )
  .catch((e) => console.warn(`  (audit row not written: ${e.message})`));

console.log(`\nCorrected bale ${bale.bale_number} to ${targetName}.`);
await pg.close();
