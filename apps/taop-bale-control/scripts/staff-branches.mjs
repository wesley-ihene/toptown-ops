#!/usr/bin/env node
/**
 * Assign each member of staff to a shop, and retire the generic placeholder
 * accounts left over from provisioning.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/staff-branches.mjs --list      # what exists now
 *   node scripts/staff-branches.mjs             # dry run of the proposed changes
 *   node scripts/staff-branches.mjs --apply
 *   sudo systemctl start taop-bale
 *
 * The shop is read from the bracketed part of the display name, e.g.
 * "Kerry Iki (Lae Malaita)" -> "Lae – Malaita Street". A name that matches
 * more than one shop ("Lisah Gane (Bena Road / Luvalave)") is left blank,
 * which means "appears at every shop" — the same treatment the administrator
 * and operations manager get.
 *
 * Placeholder accounts are those whose display name IS a role rather than a
 * person: "Pricing Clerk (Lae Malaita Street)", "Supervisor (POM Waigani)",
 * "Floor Supervisor". Administrator, Accounts Officer, Procurement Lead and
 * the Operations Manager are never touched — those are working logins that
 * simply happen to be named after their role.
 */
import { PGlite } from "@electric-sql/pglite";

const args = process.argv.slice(2);
const apply = args.includes("--apply");
const listOnly = args.includes("--list");

const BRANCHES = [
  "POM – Waigani",
  "Goroka – Bena Road",
  "Goroka – Luvalave",
  "Lae – Malaita Street",
  "Lae – 5th Street",
];

// Loose aliases so "(Lae Malaita)" and "(Lae Malaita Street)" both resolve.
const ALIASES = [
  { match: /waigani/i, branch: "POM – Waigani" },
  { match: /bena\s*road/i, branch: "Goroka – Bena Road" },
  { match: /luvalave/i, branch: "Goroka – Luvalave" },
  { match: /malaita/i, branch: "Lae – Malaita Street" },
  { match: /5th\s*street/i, branch: "Lae – 5th Street" },
];

// Names that are a job title rather than a person.
const PLACEHOLDER = /^(pricing clerk|supervisor|floor supervisor|operations manager|system admin)\b/i;
// Never deactivate these, whatever their name looks like. "manager" is here
// because the operations manager account is legitimately named after its role
// ("Operations Manager") and is a working login, not a leftover placeholder.
const PROTECTED_ROLES = new Set(["administrator", "accounts", "procurement", "manager"]);

const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;

const profiles = (
  await pg.query(
    `select user_id, email, display_name, role, active, branch
       from app_profiles order by role, display_name`,
  )
).rows;

if (listOnly) {
  console.log("\n  active  role            branch                    name (email)");
  for (const p of profiles) {
    console.log(
      `  ${p.active ? "yes   " : "no    "}  ${String(p.role).padEnd(15)} ` +
        `${String(p.branch ?? "— all shops").padEnd(25)} ${p.display_name} (${p.email})`,
    );
  }
  console.log();
  await pg.close();
  process.exit(0);
}

function resolveBranch(name) {
  const hits = ALIASES.filter((a) => a.match.test(name));
  // Two or more shops named, or none, means the person is not tied to one.
  return hits.length === 1 ? hits[0].branch : null;
}

const branchPlan = [];
const retirePlan = [];

for (const p of profiles) {
  const isPlaceholder =
    PLACEHOLDER.test(p.display_name) && !PROTECTED_ROLES.has(p.role);

  if (isPlaceholder) {
    if (p.active) retirePlan.push(p);
    continue;
  }
  const branch = resolveBranch(p.display_name);
  if (branch !== (p.branch ?? null)) branchPlan.push({ ...p, newBranch: branch });
}

console.log("\n=== SHOP ASSIGNMENT ===\n");
if (!branchPlan.length) console.log("  nothing to change");
for (const p of branchPlan) {
  console.log(
    `  ${String(p.display_name).padEnd(34)} ${String(p.branch ?? "— all shops").padEnd(24)}` +
      ` ->  ${p.newBranch ?? "— all shops (covers more than one)"}`,
  );
}

console.log("\n=== PLACEHOLDER ACCOUNTS TO DEACTIVATE ===\n");
if (!retirePlan.length) console.log("  none");
for (const p of retirePlan) {
  console.log(`  ${String(p.display_name).padEnd(34)} ${p.role.padEnd(15)} ${p.email}`);
}

console.log("\n=== LEFT ALONE ===\n");
for (const p of profiles) {
  if (branchPlan.some((x) => x.user_id === p.user_id)) continue;
  if (retirePlan.some((x) => x.user_id === p.user_id)) continue;
  console.log(
    `  ${String(p.display_name).padEnd(34)} ${String(p.role).padEnd(15)} ` +
      `${p.active ? "" : "(already inactive) "}${p.branch ?? "— all shops"}`,
  );
}

if (!apply) {
  console.log(
    `\nDRY RUN — nothing written. ${branchPlan.length} shop change(s), ` +
      `${retirePlan.length} account(s) to deactivate. Re-run with --apply.\n`,
  );
  await pg.close();
  process.exit(0);
}

for (const p of branchPlan) {
  await pg.query(`update app_profiles set branch = $1 where user_id = $2`, [
    p.newBranch,
    p.user_id,
  ]);
}
for (const p of retirePlan) {
  await pg.query(`update app_profiles set active = false where user_id = $1`, [p.user_id]);
  // Sign them out too, so a placeholder session cannot keep working.
  await pg.query(`delete from "session" where "userId" = $1`, [p.user_id]).catch(() => undefined);
}

await pg
  .query(
    `insert into audit_log (entity_type, entity_id, action, actor_name, details)
     values ('profile', 'bulk', 'staff_branches_set', 'staff-branches script', $1)`,
    [
      JSON.stringify({
        assigned: branchPlan.map((p) => ({ name: p.display_name, branch: p.newBranch })),
        deactivated: retirePlan.map((p) => p.display_name),
      }),
    ],
  )
  .catch((e) => console.warn(`  (audit row not written: ${e.message})`));

console.log(
  `\nApplied. ${branchPlan.length} shop assignment(s), ${retirePlan.length} account(s) deactivated.\n`,
);
await pg.close();
