#!/usr/bin/env node
/**
 * Provision TAOP Bale Control accounts directly in the embedded database.
 * Replaces the demo bootstrap entirely: creates the six role accounts with
 * YOUR passwords, marks the database as seeded (so the app never creates
 * demo users or demo data), and installs the standard SOP GP policy.
 *
 * The service MUST be stopped while this runs:
 *   sudo systemctl stop taop-bale
 *   node scripts/provision.mjs 'admin@baletaop.local' '<admin password>' '<staff password>'
 *   sudo systemctl start taop-bale
 *
 * Accounts created/updated (staff share the staff password until changed by
 * re-running this script):
 *   admin@<domain>        administrator
 *   manager@<domain>      manager
 *   supervisor@<domain>   supervisor
 *   clerk@<domain>        pricing_clerk
 *   accounts@<domain>     accounts
 *   procurement@<domain>  procurement
 * where <domain> is taken from the admin email you pass in.
 *
 * Idempotent: safe to re-run to change passwords. Old *@taop.local demo
 * profiles, if any exist, are deactivated.
 */
import { randomUUID } from "node:crypto";
import { PGlite } from "@electric-sql/pglite";
import { hashPassword, verifyPassword } from "better-auth/crypto";

const [, , adminEmail, adminPassword, staffPassword] = process.argv;
if (!adminEmail || !adminPassword || !staffPassword) {
  console.error(
    "Usage: node scripts/provision.mjs <admin-email> <admin-password> <staff-password>",
  );
  process.exit(1);
}
if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(adminEmail)) {
  console.error(`"${adminEmail}" is not a valid email (needs a dot after @, e.g. admin@baletaop.local).`);
  process.exit(1);
}
for (const [label, pw] of [["Admin", adminPassword], ["Staff", staffPassword]]) {
  if (pw.length < 8) {
    console.error(`${label} password must be at least 8 characters.`);
    process.exit(1);
  }
}

const domain = adminEmail.split("@")[1];
const ACCOUNTS = [
  { email: adminEmail, name: "Administrator", role: "administrator", password: adminPassword },
  { email: `manager@${domain}`, name: "Operations Manager", role: "manager", password: staffPassword },
  { email: `supervisor@${domain}`, name: "Floor Supervisor", role: "supervisor", password: staffPassword },
  { email: `clerk@${domain}`, name: "Pricing Clerk", role: "pricing_clerk", password: staffPassword },
  { email: `accounts@${domain}`, name: "Accounts Officer", role: "accounts", password: staffPassword },
  { email: `procurement@${domain}`, name: "Procurement Lead", role: "procurement", password: staffPassword },
];

const dataDir = process.env.PGLITE_DATA_DIR || "./data/pglite";
console.log(`Opening database at ${dataDir} …`);
const pg = new PGlite(dataDir);
await pg.waitReady;

// Sanity: the app must have run its migrations at least once.
const t = await pg.query(
  `select count(*)::int as n from information_schema.tables
   where table_name in ('user', 'app_profiles')`,
);
if (t.rows[0].n < 2) {
  console.error(
    "Database tables missing — start the app once first (sudo systemctl start taop-bale), then stop it and re-run.",
  );
  await pg.close();
  process.exit(1);
}

for (const acc of ACCOUNTS) {
  const hash = await hashPassword(acc.password);
  if (!(await verifyPassword({ hash, password: acc.password }))) {
    console.error(`Hash self-check failed for ${acc.email} — aborting.`);
    await pg.close();
    process.exit(1);
  }

  const existing = await pg.query(`select id from "user" where email = $1`, [acc.email]);
  let userId = existing.rows[0]?.id;

  if (userId) {
    await pg.query(`update "user" set name = $1, "updatedAt" = now() where id = $2`, [acc.name, userId]);
    const cred = await pg.query(
      `update "account" set password = $1, "updatedAt" = now()
       where "userId" = $2 and "providerId" = 'credential' returning id`,
      [hash, userId],
    );
    if (!cred.rows.length) {
      await pg.query(
        `insert into "account" (id, "accountId", "providerId", "userId", password, "createdAt", "updatedAt")
         values ($1, $2, 'credential', $2, $3, now(), now())`,
        [randomUUID(), userId, hash],
      );
    }
    console.log(`Updated ${acc.email} (${acc.role})`);
  } else {
    userId = randomUUID();
    await pg.query(
      `insert into "user" (id, name, email, "emailVerified", "createdAt", "updatedAt")
       values ($1, $2, $3, true, now(), now())`,
      [userId, acc.name, acc.email],
    );
    await pg.query(
      `insert into "account" (id, "accountId", "providerId", "userId", password, "createdAt", "updatedAt")
       values ($1, $2, 'credential', $2, $3, now(), now())`,
      [randomUUID(), userId, hash],
    );
    console.log(`Created ${acc.email} (${acc.role})`);
  }

  await pg.query(
    `insert into app_profiles (user_id, email, display_name, role, active)
     values ($1, $2, $3, $4, true)
     on conflict (user_id) do update set
       email = excluded.email, display_name = excluded.display_name,
       role = excluded.role, active = true`,
    [userId, acc.email, acc.name, acc.role],
  );
}

// Deactivate any leftover demo profiles and disarm the demo bootstrap forever.
await pg.query(
  `update app_profiles set active = false
   where email like '%@taop.local' and email not in (${ACCOUNTS.map((_, i) => `$${i + 1}`).join(",")})`,
  ACCOUNTS.map((a) => a.email),
);
await pg.query(
  `insert into seed_meta (key, value) values ('demo_data', '1')
   on conflict (key) do update set value = '1', updated_at = now()`,
);

// Standard SOP policy so the Policies page starts populated (only if empty).
const pol = await pg.query(`select count(*)::int as n from gp_policies`);
if (pol.rows[0].n === 0) {
  await pg.query(
    `insert into gp_policies (name, strong_min, approved_min, review_min, active, notes)
     values ('Standard release policy', 40, 30, 25, true,
       'TopTown SOP: 40% GP target; below 40% can be acceptable at management discretion')`,
  );
  console.log("Installed standard GP policy (40 / 30 / 25).");
}

// Invalidate all sessions so everyone signs in fresh.
await pg.query(`delete from "session"`);

console.log("\nDone. Accounts ready:");
for (const acc of ACCOUNTS) console.log(`  ${acc.email}  (${acc.role})`);
console.log("Staff accounts share the staff password — change any of them by re-running this script.");
await pg.close();
