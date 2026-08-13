#!/usr/bin/env node
/**
 * Add or update a single TAOP Bale Control account, or deactivate one.
 * The service MUST be stopped while this runs (embedded database):
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/add-user.mjs <email> "<Display Name>" <role> <password>
 *   node scripts/add-user.mjs --deactivate <email>
 *   sudo systemctl start taop-bale
 *
 * Roles: pricing_clerk | supervisor | manager | accounts | procurement | administrator
 * Idempotent: an existing account gets its name, role, and password updated.
 */
import { randomUUID } from "node:crypto";
import { PGlite } from "@electric-sql/pglite";
import { hashPassword, verifyPassword } from "better-auth/crypto";

const ROLES = ["pricing_clerk", "supervisor", "manager", "accounts", "procurement", "administrator"];
const args = process.argv.slice(2);

const dataDir = process.env.PGLITE_DATA_DIR || "./data/pglite";
const pg = new PGlite(dataDir);
await pg.waitReady;

async function fail(msg) {
  console.error(msg);
  await pg.close();
  process.exit(1);
}

if (args[0] === "--deactivate") {
  const email = args[1];
  if (!email) await fail("Usage: node scripts/add-user.mjs --deactivate <email>");
  const r = await pg.query(`update app_profiles set active = false where email = $1 returning user_id`, [email]);
  if (!r.rows.length) await fail(`No profile found for ${email}.`);
  await pg.query(`delete from "session" where "userId" = $1`, [r.rows[0].user_id]);
  console.log(`Deactivated ${email} (account kept, sign-in blocked by profile check).`);
  await pg.close();
  process.exit(0);
}

const [email, name, role, password] = args;
if (!email || !name || !role || !password) {
  await fail('Usage: node scripts/add-user.mjs <email> "<Display Name>" <role> <password>');
}
if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) await fail(`"${email}" is not a valid email.`);
if (!ROLES.includes(role)) await fail(`Role must be one of: ${ROLES.join(", ")}`);
if (password.length < 8) await fail("Password must be at least 8 characters.");

const hash = await hashPassword(password);
if (!(await verifyPassword({ hash, password }))) await fail("Hash self-check failed — aborting.");

const existing = await pg.query(`select id from "user" where email = $1`, [email]);
let userId = existing.rows[0]?.id;

if (userId) {
  await pg.query(`update "user" set name = $1, "updatedAt" = now() where id = $2`, [name, userId]);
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
  console.log(`Updated ${email}`);
} else {
  userId = randomUUID();
  await pg.query(
    `insert into "user" (id, name, email, "emailVerified", "createdAt", "updatedAt")
     values ($1, $2, $3, true, now(), now())`,
    [userId, name, email],
  );
  await pg.query(
    `insert into "account" (id, "accountId", "providerId", "userId", password, "createdAt", "updatedAt")
     values ($1, $2, 'credential', $2, $3, now(), now())`,
    [randomUUID(), userId, hash],
  );
  console.log(`Created ${email}`);
}

await pg.query(
  `insert into app_profiles (user_id, email, display_name, role, active)
   values ($1, $2, $3, $4, true)
   on conflict (user_id) do update set
     email = excluded.email, display_name = excluded.display_name,
     role = excluded.role, active = true`,
  [userId, email, name, role],
);
await pg.query(`delete from "session" where "userId" = $1`, [userId]);

console.log(`  role: ${role}  name: ${name}`);
await pg.close();
