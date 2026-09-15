#!/usr/bin/env node
/**
 * Change a person's display name without touching their password.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/rename-staff.mjs <email> "<New Display Name>" [--apply]
 *   sudo systemctl start taop-bale
 *
 * add-user.mjs also updates the display name, but it requires a password and
 * resets it — no good for a rename. This changes the name only.
 *
 * The name matters beyond cosmetics: staff-branches.mjs reads the bracketed
 * part to decide which shop someone belongs to, and a name naming two shops
 * ("Lisah Gane (Bena Road / Luvalave)") resolves to none, which means "appears
 * at every shop". Run staff-branches.mjs --apply afterwards to apply the shop.
 */
import { PGlite } from "@electric-sql/pglite";

const args = process.argv.slice(2);
const apply = args.includes("--apply");
const [email, newName] = args.filter((a) => !a.startsWith("--"));

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

async function fail(m) {
  console.error(`\n${m}\n`);
  await pg.close();
  process.exit(1);
}

if (!email || !newName) {
  await fail('Usage: node scripts/rename-staff.mjs <email> "<New Display Name>" [--apply]');
}

const p = (
  await pg.query(`select user_id, display_name, role, branch from app_profiles where email = $1`, [
    email,
  ])
).rows[0];
if (!p) await fail(`No profile for ${email}.`);

console.log(`\n  ${email}`);
console.log(`  role:   ${p.role}`);
console.log(`  name:   ${p.display_name}`);
console.log(`       -> ${newName}`);
console.log(`  shop:   ${p.branch ?? "— all shops"}  (set by staff-branches.mjs, run it after)\n`);

if (!apply) {
  console.log("DRY RUN — nothing written. Re-run with --apply.\n");
  await pg.close();
  process.exit(0);
}

await pg.query("begin");
try {
  await pg.query(`update app_profiles set display_name = $1 where user_id = $2`, [
    newName,
    p.user_id,
  ]);
  await pg.query(`update "user" set name = $1, "updatedAt" = now() where id = $2`, [
    newName,
    p.user_id,
  ]);
  await pg.query(
    `insert into audit_log (entity_type, entity_id, action, actor_name, details)
     values ('profile', $1, 'renamed', 'rename-staff script', $2)`,
    [String(p.user_id), JSON.stringify({ email, from: p.display_name, to: newName })],
  );
  await pg.query("commit");
  console.log(`Applied. Now run: node scripts/staff-branches.mjs --apply\n`);
} catch (e) {
  await pg.query("rollback");
  await fail(`FAILED — rolled back: ${e.message}`);
}

await pg.close();
