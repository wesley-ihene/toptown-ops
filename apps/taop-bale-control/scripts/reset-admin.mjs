#!/usr/bin/env node
/**
 * One-time admin credential reset for TAOP Bale Control (self-hosted).
 *
 * The database is embedded (PGLite) inside the app process, so the service
 * MUST be stopped before running this — two processes on the same data dir
 * can corrupt it.
 *
 *   sudo systemctl stop taop-bale
 *   node scripts/reset-admin.mjs 'admin@baletaop.local' 'YourNewStrongPassword'
 *   sudo systemctl start taop-bale
 *
 * Renames the admin account's email, sets a new password (Better Auth scrypt),
 * and invalidates existing sessions. Verifies the hash before writing anything.
 */
import { PGlite } from "@electric-sql/pglite";
import { hashPassword, verifyPassword } from "better-auth/crypto";

const [, , newEmail, newPassword] = process.argv;
if (!newEmail || !newPassword) {
  console.error("Usage: node scripts/reset-admin.mjs <new-email> <new-password>");
  process.exit(1);
}
if (newPassword.length < 8) {
  console.error("Password must be at least 8 characters.");
  process.exit(1);
}
if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(newEmail)) {
  console.error(
    `"${newEmail}" is not a valid email address — sign-in validation requires a dot after the @ (e.g. admin@baletaop.local).`,
  );
  process.exit(1);
}

const dataDir = process.env.PGLITE_DATA_DIR || "./data/pglite";
console.log(`Opening database at ${dataDir} …`);
const pg = new PGlite(dataDir);
await pg.waitReady;

const OLD_EMAIL = "admin@taop.local";
const found = await pg.query(
  `select id, email from "user" where email = $1 or email = $2
   order by (email = $2) desc limit 1`,
  [OLD_EMAIL, newEmail],
);
if (!found.rows.length) {
  console.error(`No admin account found (looked for ${OLD_EMAIL} and ${newEmail}).`);
  await pg.close();
  process.exit(1);
}
const { id, email: currentEmail } = found.rows[0];
console.log(`Found admin user ${id} (${currentEmail})`);

// Hash and self-verify BEFORE touching the database.
const hash = await hashPassword(newPassword);
const ok = await verifyPassword({ hash, password: newPassword });
if (!ok) {
  console.error("Password hash self-check failed — aborting, nothing was changed.");
  await pg.close();
  process.exit(1);
}

await pg.query(
  `update "user" set email = $1, name = 'Administrator', "updatedAt" = now() where id = $2`,
  [newEmail, id],
);
await pg.query(
  `update "account" set password = $1, "updatedAt" = now()
   where "userId" = $2 and "providerId" = 'credential'`,
  [hash, id],
);
await pg.query(`update app_profiles set email = $1, display_name = 'Administrator' where user_id = $2`, [
  newEmail,
  id,
]);
await pg.query(`delete from "session" where "userId" = $1`, [id]);

console.log(`Done. Admin is now ${newEmail} — sign in with the new password.`);
console.log("Remember to change or deactivate the other demo accounts too.");
await pg.close();
