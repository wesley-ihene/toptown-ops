#!/usr/bin/env node
import { gunzipSync } from "node:zlib";
import { readFile } from "node:fs/promises";
import { PGlite } from "@electric-sql/pglite";

const source = process.argv[2];
if (!source) {
  console.error("usage: node scripts/verify-sql-backup.mjs <backup.sql.gz>");
  process.exit(2);
}

const sql = gunzipSync(await readFile(source)).toString("utf8");
if (!sql.endsWith("-- TAOP_SQL_BACKUP_COMPLETE\n")) {
  throw new Error("backup completion marker is missing");
}

const db = new PGlite({ dataDir: "memory://", debug: 0 });
try {
  await db.waitReady;
  await db.exec(sql);
  const result = await db.query(`
    select
      (select count(*)::int from bales) as bales,
      (select count(*)::int from "user") as users,
      (select count(*)::int from app_profiles where active = true) as active_profiles,
      (select coalesce(sum(sales_value), 0)::text from releases) as released_sales
  `);
  const row = result.rows[0];
  if (!row || Number(row.bales) < 1 || Number(row.users) < 1 || Number(row.active_profiles) < 1) {
    throw new Error(`restored SQL backup has invalid counts: ${JSON.stringify(row)}`);
  }
  console.log(JSON.stringify({ ok: true, ...row }));
} finally {
  await db.close().catch(() => undefined);
}
