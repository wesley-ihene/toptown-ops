/**
 * Structured-records exporter: publishes released bales into the toptown-ops
 * pipeline (`records/structured/pricing_stock_release/<branch_slug>/<date>.json`)
 * in the exact format TopTown Capture's pipeline.py produces, so the ops/CEO
 * dashboards consume Bale Control data with zero changes — plus additive
 * cost/GP fields that new dashboard KPIs can read.
 *
 * INERT unless TAOP_STRUCTURED_ROOT is set (e.g.
 * /home/clawadmin/.openclaw/workspace/toptown-ops/records/structured).
 * Point it at a preview directory to test, flip to the real tree at cutover.
 *
 * Idempotent: each call REBUILDS the whole branch/date file from the database
 * (all releases for that branch on that date), then writes atomically
 * (tmp + rename) with a `.governance.json` sidecar, mirroring pipeline.py.
 */
import { getSql } from "@/lib/db";

/** Bale Control branch labels -> toptown-ops canonical branch slugs. */
const BRANCH_SLUGS: Record<string, string> = {
  "POM – Waigani": "waigani",
  "Goroka – Bena Road": "bena_road",
  "Goroka – Luvalave": "luvalave",
  "Lae – Malaita Street": "lae_malaita",
  "Lae – 5th Street": "lae_5th_street",
};

function structuredRoot(): string | undefined {
  const env = (
    globalThis as { process?: { env?: Record<string, string | undefined> } }
  ).process?.env;
  return env?.TAOP_STRUCTURED_ROOT?.trim() || undefined;
}

const money = (v: number) => v.toFixed(2);
const n = (v: unknown) => Number(v ?? 0);

export async function exportStructuredRelease(
  branchLabel: string,
  dateISO: string,
): Promise<void> {
  const root = structuredRoot();
  if (!root) return; // exporter disabled (preview / pre-cutover)

  const slug = BRANCH_SLUGS[branchLabel];
  if (!slug) {
    console.warn(`[structured-export] unknown branch "${branchLabel}" — skipped`);
    return;
  }

  const sql = await getSql();
  const rows = await sql<{
    bale_number: string;
    process_date: string;
    item_code: string;
    weight_kg: string;
    quantity: string;
    sales_value: string;
    cost_total: string | null;
    gp_amount: string | null;
    gp_pct: string | null;
    grade_schema: string | null;
    d_qty: string | null;
    approved_by: string;
    released_at: string;
  }>`
    select b.bale_number, b.process_date::text, b.item_code, b.weight_kg::text,
           r.quantity::text, r.sales_value::text,
           v.cost_total::text, v.gp_amount::text, v.gp_pct::text,
           v.grade_schema, v.d_qty::text,
           r.approved_by, r.released_at::text
    from releases r
    join bales b on b.id = r.bale_id
    join bale_versions v on v.id = r.version_id
    where b.branch = ${branchLabel} and r.released_at::date = ${dateISO}::date
    order by r.released_at asc
  `;
  if (rows.length === 0) return;

  const totalAmount = rows.reduce((a, r) => a + n(r.sales_value), 0);
  const totalQty = rows.reduce((a, r) => a + n(r.quantity), 0);
  const totalWeight = rows.reduce((a, r) => a + n(r.weight_kg), 0);
  const totalCost = rows.reduce((a, r) => a + n(r.cost_total), 0);
  const totalGp = rows.reduce((a, r) => a + n(r.gp_amount), 0);
  const v2Rows = rows.filter((r) => r.grade_schema === "cream_abcd_v2");
  if (v2Rows.some((r) => r.d_qty == null)) {
    throw new Error("V2 bale missing D quantity — cannot export damaged quantity.");
  }
  const damagedQuantity = v2Rows.reduce((a, r) => a + n(r.d_qty), 0);
  const approvers = [...new Set(rows.map((r) => r.approved_by))].join(", ");
  const nowISO = new Date().toISOString();

  const doc = {
    branch: slug,
    branch_slug: slug,
    capture: {
      change_reason: null,
      report_id: `taop-bale-control:${slug}:${dateISO}`,
      submitted_at: nowISO,
      submitted_by: approvers,
      version: 1,
    },
    confidence: 1.0,
    date: dateISO,
    export_allowed: true,
    items: rows.map((r, i) => {
      const qty = n(r.quantity);
      const amount = n(r.sales_value);
      return {
        amount: money(amount),
        bale_id: r.bale_number,
        item_name: r.item_code,
        item_resolved: false,
        price_per_piece: money(qty > 0 ? amount / qty : 0),
        qty,
        record_number: i + 1,
        weight_kg: String(n(r.weight_kg)),
        // Additive fields (absent from Capture records; safe for old readers):
        //
        // bale_id is only the shop's daily sequence number, so it is NOT unique
        // inside this file: a bale priced yesterday but released today sits
        // beside today's bale carrying the same number. bale_ref is the stable
        // key — branch, the date it was priced, and the number.
        process_date: r.process_date,
        bale_ref: `${slug}-${r.process_date}-${r.bale_number}`,
        cost_amount: r.cost_total != null ? money(n(r.cost_total)) : null,
        gp_amount: r.gp_amount != null ? money(n(r.gp_amount)) : null,
        gp_pct: r.gp_pct != null ? money(n(r.gp_pct)) : null,
      };
    }),
    metrics: {
      bales_released: rows.length,
      total_amount: money(totalAmount),
      total_qty: totalQty,
      damaged_quantity: v2Rows.length ? damagedQuantity : null,
      damaged_quantity_coverage: v2Rows.length === rows.length ? "COMPLETE" : "PARTIAL",
      total_weight_kg: String(totalWeight),
      // Additive GP metrics for new dashboard KPIs:
      total_cost: money(totalCost),
      gp_amount: money(totalGp),
      gp_pct: money(totalAmount > 0 ? (totalGp / totalAmount) * 100 : 0),
    },
    parse_mode: "structured_form",
    provenance: {
      prepared_by: approvers,
      role: "manager",
      system: "taop_bale_control",
    },
    report_date: dateISO,
    signal_type: "pricing_stock_release",
    source: "taop_bale_control",
    status: "accepted",
    warnings: [] as Array<{ code: string; message: string }>,
  };

  const fs = await import("node:fs/promises");
  const path = await import("node:path");
  const dir = path.join(root, "pricing_stock_release", slug);
  await fs.mkdir(dir, { recursive: true });

  const target = path.join(dir, `${dateISO}.json`);
  const tmp = `${target}.tmp-taop`;
  await fs.writeFile(tmp, JSON.stringify(doc, null, 2) + "\n", "utf8");
  await fs.rename(tmp, target);

  const governance = {
    generated_at: nowISO,
    source: "taop_bale_control",
    signal_type: "pricing_stock_release",
    branch_slug: slug,
    report_date: dateISO,
    record_count: rows.length,
    governed: true,
    note: "Released bales from TAOP Bale Control (invoice-linked cost, management-approved).",
  };
  const govTarget = path.join(dir, `${dateISO}.governance.json`);
  const govTmp = `${govTarget}.tmp-taop`;
  await fs.writeFile(govTmp, JSON.stringify(governance, null, 2) + "\n", "utf8");
  await fs.rename(govTmp, govTarget);

  console.log(
    `[structured-export] wrote ${target} (${rows.length} bales, K${money(totalAmount)}, GP ${doc.metrics.gp_pct}%)`,
  );
}
