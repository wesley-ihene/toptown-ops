import { readFile, stat } from "node:fs/promises";
import { gunzipSync } from "node:zlib";
import { PGlite } from "/home/clawadmin/.openclaw/workspace/toptown-ops/apps/taop-bale-control/node_modules/@electric-sql/pglite/dist/index.js";

const [source, target] = process.argv.slice(2);
if (!source?.endsWith(".sql.gz") || !target || target.endsWith("/pglite")) {
  throw new Error("usage: node taop-restore-sql-on-disk.mjs <backup.sql.gz> <new-empty-directory>");
}
try {
  await stat(target);
  throw new Error(`Refusing existing restore target: ${target}`);
} catch (error) {
  if (error.code !== "ENOENT") throw error;
}
const sql = gunzipSync(await readFile(source)).toString("utf8");
if (!sql.endsWith("-- TAOP_SQL_BACKUP_COMPLETE\n")) {
  throw new Error("Backup completion marker missing");
}
const db = new PGlite({ dataDir: target });
try {
  await db.waitReady;
  await db.exec(sql);
  const rows = (await db.query(`select
    (select count(*)::int from bales) as bales,
    (select count(*)::int from bale_versions) as bale_versions,
    (select count(*)::int from releases) as releases,
    (select count(*)::int from "user") as users,
    (select count(*)::int from app_profiles) as app_profiles,
    (select count(*)::int from _migrations where name = '0009_five_grade_bales.sql') as migration_0009,
    (select count(*)::int from information_schema.columns where table_name = 'bale_versions'
      and column_name in ('grade_schema', 'cream_qty', 'cream_value', 'd_qty')) as new_grade_columns`)).rows;
  if (rows.length !== 1 || rows[0].bales < 1 || rows[0].users < 1) {
    throw new Error(`Restored counts invalid: ${JSON.stringify(rows)}`);
  }
  if (rows[0].migration_0009 !== 0 || rows[0].new_grade_columns !== 0) {
    throw new Error(`Rollback backup is not an old-schema snapshot: ${JSON.stringify(rows[0])}`);
  }
  await db.exec("checkpoint");
  console.log(JSON.stringify({ source, target, restored: rows[0] }));
} finally {
  await db.close();
}
