import { PGlite } from "@electric-sql/pglite";
const pg = new PGlite(process.env.PGLITE_DATA_DIR || "./data/pglite");
await pg.waitReady;
const q = async (label, sql) => {
  try {
    console.log(label, JSON.stringify((await pg.query(sql)).rows));
  } catch (e) {
    console.log(label, "ERROR:", e.message);
  }
};
await q("migrations:", "select name from _migrations order by name");
await q("centres:", "select code, name from centres order by code");
await q("branches:", "select c.code as centre, b.slug, b.name from branches b join centres c on c.id = b.centre_id order by c.code, b.slug");
await q("new tables:", "select table_name from information_schema.tables where table_name in ('stock_units','stock_transfers') order by table_name");
await pg.close();
