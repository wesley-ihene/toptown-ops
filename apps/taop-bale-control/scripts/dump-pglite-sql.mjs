#!/usr/bin/env node
import { gzipSync } from "node:zlib";
import { mkdir, readFile, readdir, rename, writeFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { PGlite } from "@electric-sql/pglite";

const dataDir = process.argv[2] || process.env.PGLITE_DATA_DIR || "./data/pglite";
const target = process.argv[3];
if (!target?.endsWith(".sql.gz")) {
  console.error("usage: node scripts/dump-pglite-sql.mjs <data-dir> <target.sql.gz>");
  process.exit(2);
}

const quoteIdent = (value) => `"${String(value).replaceAll('"', '""')}"`;
const db = new PGlite({ dataDir, debug: 0 });

try {
  await db.waitReady;
  await db.exec("checkpoint");

  const migrationDir = resolve("migrations");
  const migrationNames = (await readdir(migrationDir)).filter((name) => name.endsWith(".sql")).sort();
  const migrations = await Promise.all(
    migrationNames.map(async (name) => `\n-- ${name}\n${await readFile(resolve(migrationDir, name), "utf8")}\n`),
  );

  const tableRows = await db.query(`
    select table_name from information_schema.tables
    where table_schema = 'public' and table_type = 'BASE TABLE'
    order by table_name
  `);
  const tables = tableRows.rows.map((row) => row.table_name);

  const foreignKeys = await db.query(`
    select tc.table_name, ccu.table_name as parent_table
    from information_schema.table_constraints tc
    join information_schema.constraint_column_usage ccu
      on ccu.constraint_schema = tc.constraint_schema and ccu.constraint_name = tc.constraint_name
    where tc.constraint_schema = 'public' and tc.constraint_type = 'FOREIGN KEY'
  `);
  const dependencies = new Map(tables.map((table) => [table, new Set()]));
  for (const row of foreignKeys.rows) {
    if (row.table_name !== row.parent_table && dependencies.has(row.table_name)) {
      dependencies.get(row.table_name).add(row.parent_table);
    }
  }
  const orderedTables = [];
  const remaining = new Set(tables);
  while (remaining.size) {
    const ready = [...remaining].filter((table) =>
      [...dependencies.get(table)].every((parent) => !remaining.has(parent)),
    );
    if (!ready.length) ready.push([...remaining].sort()[0]);
    for (const table of ready.sort()) {
      orderedTables.push(table);
      remaining.delete(table);
    }
  }

  const lines = [
    "-- TAOP Bale Control logical SQL backup",
    `-- created_at: ${new Date().toISOString()}`,
    "-- restore into an empty PostgreSQL/PGlite database",
    "set client_min_messages = warning;",
    "begin;",
    "create table if not exists _migrations (name text primary key, applied_at timestamptz not null default now());",
    ...migrations,
    `truncate table ${orderedTables.map(quoteIdent).join(", ")} restart identity cascade;`,
  ];

  const counts = {};
  for (const table of orderedTables) {
    const columnRows = await db.query(`
      select column_name from information_schema.columns
      where table_schema = 'public' and table_name = $1
      order by ordinal_position
    `, [table]);
    const columns = columnRows.rows.map((row) => row.column_name);
    const quotedColumns = columns.map(quoteIdent);
    const valueSql = columns.map((column) => `quote_nullable(${quoteIdent(column)}::text)`).join(", ");
    const dataRows = await db.query(
      `select concat_ws(', ', ${valueSql}) as sql_values from ${quoteIdent(table)}`,
    );
    counts[table] = dataRows.rows.length;
    lines.push(`\n-- ${table}: ${dataRows.rows.length} row(s)`);
    for (const row of dataRows.rows) {
      lines.push(
        `insert into ${quoteIdent(table)} (${quotedColumns.join(", ")}) values (${row.sql_values});`,
      );
    }
  }

  const sequenceRows = await db.query(`
    select table_name, column_name from information_schema.columns
    where table_schema = 'public' and column_default like 'nextval(%'
    order by table_name, ordinal_position
  `);
  for (const row of sequenceRows.rows) {
    const table = quoteIdent(row.table_name);
    const column = quoteIdent(row.column_name);
    lines.push(
      `select setval(pg_get_serial_sequence('${row.table_name}', '${row.column_name}'), coalesce((select max(${column}) from ${table}), 1), (select count(*) > 0 from ${table}));`,
    );
  }

  lines.push("commit;", `-- table_counts: ${JSON.stringify(counts)}`, "-- TAOP_SQL_BACKUP_COMPLETE", "");
  const compressed = gzipSync(lines.join("\n"), { level: 9 });
  const temporary = `${target}.tmp`;
  await mkdir(dirname(target), { recursive: true, mode: 0o700 });
  await writeFile(temporary, compressed, { mode: 0o600 });
  await rename(temporary, target);
  console.log(JSON.stringify({ target, compressedBytes: compressed.length, counts }));
} finally {
  await db.close().catch(() => undefined);
}
