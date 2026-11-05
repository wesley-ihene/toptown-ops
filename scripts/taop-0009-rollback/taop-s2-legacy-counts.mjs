import { PGlite } from "/home/clawadmin/.openclaw/workspace/toptown-ops/apps/taop-bale-control/node_modules/@electric-sql/pglite/dist/index.js";

const dir = process.argv[2];
if (!dir?.startsWith("/tmp/")) throw new Error("Pass the restored S2 scratch directory under /tmp");
const db = new PGlite({ dataDir: dir });
try {
  await db.waitReady;
  const q = `a_qty <> trunc(a_qty) or b_qty <> trunc(b_qty) or c_qty <> trunc(c_qty)
    or a_reduced_qty <> trunc(a_reduced_qty)`;
  const v = `a_value <> trunc(a_value) or b_value <> trunc(b_value) or c_value <> trunc(c_value)
    or a_reduced_value <> trunc(a_reduced_value)`;
  const counts = (await db.query(`select
    count(*)::int as versions,
    count(*) filter (where ${q})::int as non_whole_quantity_versions,
    count(*) filter (where ${v})::int as non_whole_value_versions
    from bale_versions`)).rows[0];
  const examples = (await db.query(`select bale_id, version,
      a_qty::text, a_value::text, a_reduced_qty::text, a_reduced_value::text,
      b_qty::text, b_value::text, c_qty::text, c_value::text
    from bale_versions where ${q} or ${v}
    order by bale_id desc, version desc limit 3`)).rows;
  console.log(JSON.stringify({ counts, examples }));
} finally {
  await db.close();
}
