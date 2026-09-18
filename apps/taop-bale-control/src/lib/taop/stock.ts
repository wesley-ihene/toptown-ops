/**
 * Inventory centres and the stock layer that sits in front of bale pricing.
 *
 *   invoice (allocated to a CENTRE)
 *     -> stock units received into that centre
 *       -> transferred to a SHOP, capturing the inland freight actually paid
 *         -> priced into a bale, which inherits that freight as cost
 *
 * Kept in its own module so the existing pricing/approval/release path in
 * server.ts stays untouched.
 */
import { createServerFn } from "@tanstack/react-start";
import { getSql } from "@/lib/db";
import { authMiddleware } from "@/lib/auth/middleware";
import { canManageStock, type AppProfile, type Role } from "./types";

type ProfileRow = {
  user_id: string;
  email: string;
  display_name: string;
  role: Role;
  branch: string | null;
  active: boolean;
};

async function requireProfile(userId: string): Promise<AppProfile> {
  const sql = await getSql();
  const rows = await sql<ProfileRow>`
    select user_id, email, display_name, role, branch, active
    from app_profiles where user_id = ${userId} limit 1
  `;
  if (!rows[0] || !rows[0].active) {
    throw new Error("No active TAOP profile for this user. Contact an administrator.");
  }
  const r = rows[0];
  return {
    userId: r.user_id,
    email: r.email,
    displayName: r.display_name,
    role: r.role,
    branch: r.branch ?? null,
    active: r.active,
  };
}

async function writeAudit(
  entityType: string,
  entityId: string,
  action: string,
  actor: AppProfile | null,
  details: unknown,
) {
  const sql = await getSql();
  await sql`
    insert into audit_log (entity_type, entity_id, action, actor_user_id, actor_name, details)
    values (
      ${entityType}, ${entityId}, ${action},
      ${actor?.userId ?? null}, ${actor?.displayName ?? null}, ${JSON.stringify(details)}
    )
  `;
}

const num = (v: unknown) => Number(v ?? 0);
const round4 = (v: number) => Math.round(v * 10000) / 10000;

/* ------------------------------------------------------------------ reads */

export const listCentres = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async () => {
    const sql = await getSql();
    return sql<{ id: number; code: string; name: string; notes: string | null }>`
      select id, code, name, notes from centres where active order by code
    `;
  });

export const listBranchesWithCentre = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async () => {
    const sql = await getSql();
    return sql<{
      id: number;
      name: string;
      slug: string;
      centre_id: number;
      centre_code: string;
      centre_name: string;
    }>`
      select b.id, b.name, b.slug, b.centre_id, c.code as centre_code, c.name as centre_name
      from branches b join centres c on c.id = b.centre_id
      where b.active order by c.code, b.name
    `;
  });

/** Stock sitting at a centre, not yet sent to a shop. */
export const listCentreStock = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async () => {
    const sql = await getSql();
    return sql<{
      centre_id: number;
      centre_code: string;
      centre_name: string;
      item_code: string;
      invoice_line_id: number;
      invoice_number: string;
      units: number;
      total_weight: string;
      unit_cost: string;
    }>`
      select c.id as centre_id, c.code as centre_code, c.name as centre_name,
             l.item_code, l.id as invoice_line_id, i.invoice_number,
             count(*)::int as units,
             sum(u.weight_kg)::text as total_weight,
             l.unit_cost::text
      from stock_units u
      join centres c on c.id = u.centre_id
      join invoice_lines l on l.id = u.invoice_line_id
      join invoices i on i.id = l.invoice_id
      where u.status = 'at_centre'
      group by c.id, c.code, c.name, l.item_code, l.id, i.invoice_number, l.unit_cost
      order by c.code, l.item_code
    `;
  });

/** Individual units available to transfer out of a centre. */
export const listCentreUnits = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator((d: { centreId: number; itemCode?: string }) => d)
  .handler(async ({ data }) => {
    const sql = await getSql();
    const rows = await sql<{
      id: number;
      unit_number: string;
      item_code: string;
      weight_kg: string;
      invoice_number: string;
      unit_cost: string;
    }>`
      select u.id, u.unit_number, l.item_code, u.weight_kg::text,
             i.invoice_number, l.unit_cost::text
      from stock_units u
      join invoice_lines l on l.id = u.invoice_line_id
      join invoices i on i.id = l.invoice_id
      where u.status = 'at_centre'
        and u.centre_id = ${data.centreId}
      order by u.unit_number
    `;
    const item = data.itemCode?.trim().toUpperCase();
    return item ? rows.filter((r) => r.item_code.toUpperCase() === item) : rows;
  });

/** Stock that has landed at a shop and is waiting to be priced. */
export const listShopStock = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async () => {
    const sql = await getSql();
    return sql<{
      branch_id: number;
      branch_name: string;
      item_code: string;
      units: number;
      total_weight: string;
      avg_freight_per_kg: string;
    }>`
      select b.id as branch_id, b.name as branch_name, l.item_code,
             count(*)::int as units,
             sum(u.weight_kg)::text as total_weight,
             (sum(u.freight_per_kg * u.weight_kg) / nullif(sum(u.weight_kg), 0))::text
               as avg_freight_per_kg
      from stock_units u
      join branches b on b.id = u.branch_id
      join invoice_lines l on l.id = u.invoice_line_id
      where u.status = 'at_shop'
      group by b.id, b.name, l.item_code
      order by b.name, l.item_code
    `;
  });

/**
 * What a pricing clerk at a given shop can price, for the Process Bale
 * dropdown. Every entry carries the item code, the supplier's description,
 * the bale weight and the invoice cost line — so choosing one fills in all
 * four fields instead of the clerk typing them and risking a mismatch.
 *
 * Lines with stock waiting at that shop come first. Lines with none are still
 * listed (marked 0 available) because pricing must never be blocked by
 * inventory bookkeeping being behind.
 */
export const listPricingOptions = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator((d: { branch: string }) => d)
  .handler(async ({ data }) => {
    const sql = await getSql();

    const counts = await sql<{ invoice_line_id: number; units: number }>`
      select u.invoice_line_id, count(*)::int as units
      from stock_units u join branches b on b.id = u.branch_id
      where u.status = 'at_shop' and b.name = ${data.branch}
      group by u.invoice_line_id
    `;
    const available = new Map(counts.map((c) => [c.invoice_line_id, c.units]));

    const lines = await sql<{
      id: number;
      item_code: string;
      description: string | null;
      bale_weight_kg: string | null;
      unit_cost: string;
      effective_date: string;
      invoice_number: string;
      supplier_name: string;
    }>`
      select l.id, l.item_code, l.description, l.bale_weight_kg::text,
             l.unit_cost::text, l.effective_date::text,
             i.invoice_number, s.name as supplier_name
      from invoice_lines l
      join invoices i on i.id = l.invoice_id
      join suppliers s on s.id = i.supplier_id
      order by l.item_code, l.effective_date desc
    `;

    return lines
      .map((l) => ({
        invoiceLineId: l.id,
        itemCode: l.item_code,
        description: l.description,
        baleWeightKg: l.bale_weight_kg == null ? null : Number(l.bale_weight_kg),
        unitCost: Number(l.unit_cost),
        effectiveDate: l.effective_date,
        invoiceNumber: l.invoice_number,
        supplierName: l.supplier_name,
        unitsAvailable: available.get(l.id) ?? 0,
      }))
      .sort(
        (a, b) =>
          b.unitsAvailable - a.unitsAvailable ||
          a.itemCode.localeCompare(b.itemCode) ||
          b.effectiveDate.localeCompare(a.effectiveDate),
      );
  });

/**
 * The next bale number in the day's sequence for a shop. Bale numbers restart
 * each day at each branch, so this reads only that branch's bales for that
 * date. Non-numeric numbers (if anyone has used a letter) are ignored rather
 * than crashing the sequence.
 */
export const nextBaleNumber = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator((d: { branch: string; processDate: string }) => d)
  .handler(async ({ data }) => {
    const sql = await getSql();
    const rows = await sql<{ bale_number: string }>`
      select bale_number from bales
      where branch = ${data.branch} and process_date = ${data.processDate}::date
    `;
    const highest = rows.reduce((max, r) => {
      const n = parseInt(String(r.bale_number).replace(/\D/g, ""), 10);
      return Number.isFinite(n) && n > max ? n : max;
    }, 0);
    return {
      next: String(highest + 1).padStart(2, "0"),
      usedToday: rows.length,
    };
  });

export const listTransfers = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async () => {
    const sql = await getSql();
    return sql<{
      id: number;
      unit_number: string;
      item_code: string;
      centre_name: string;
      branch_name: string;
      freight_amount: string;
      freight_per_kg: string;
      reference: string | null;
      transferred_by: string;
      transferred_at: string;
    }>`
      select t.id, u.unit_number, l.item_code, c.name as centre_name, b.name as branch_name,
             t.freight_amount::text, t.freight_per_kg::text, t.reference,
             t.transferred_by, t.transferred_at::text
      from stock_transfers t
      join stock_units u on u.id = t.stock_unit_id
      join invoice_lines l on l.id = u.invoice_line_id
      join centres c on c.id = t.from_centre_id
      join branches b on b.id = t.to_branch_id
      order by t.transferred_at desc
      limit 200
    `;
  });

/* ----------------------------------------------------------------- writes */

/**
 * Book physical bales into a centre against an invoice line. One row per
 * bale, so each can be tracked, transferred and priced individually.
 */
export const receiveStock = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      invoiceLineId: number;
      centreId: number;
      quantity: number;
      weightKgEach?: number;
      notes?: string;
    }) => d,
  )
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canManageStock(me.role)) {
      throw new Error("Only accounts, procurement, managers or administrators can receive stock.");
    }
    const qty = Math.floor(Number(data.quantity));
    if (!Number.isFinite(qty) || qty < 1) throw new Error("Quantity must be at least 1.");
    if (qty > 500) throw new Error("Refusing to create more than 500 units in one go.");

    const sql = await getSql();
    const lines = await sql<{
      id: number;
      item_code: string;
      bale_weight_kg: string | null;
      invoice_id: number;
      invoice_number: string;
      quantity_supplied: string | null;
    }>`
      select l.id, l.item_code, l.bale_weight_kg::text, l.invoice_id,
             i.invoice_number, l.quantity_supplied::text
      from invoice_lines l join invoices i on i.id = l.invoice_id
      where l.id = ${data.invoiceLineId}
    `;
    const line = lines[0];
    if (!line) throw new Error("Invoice cost line not found.");

    const weightEach = num(data.weightKgEach) || num(line.bale_weight_kg);
    if (!(weightEach > 0)) {
      throw new Error("No bale weight on this invoice line — set a weight before receiving stock.");
    }

    const centre = await sql<{ id: number; code: string }>`
      select id, code from centres where id = ${data.centreId} and active
    `;
    if (!centre[0]) throw new Error("Inventory centre not found.");

    // Never receive more than the invoice says was supplied.
    const supplied = line.quantity_supplied != null ? num(line.quantity_supplied) : null;
    if (supplied != null && supplied > 0) {
      const already = await sql<{ n: number }>`
        select count(*)::int as n from stock_units where invoice_line_id = ${line.id}
      `;
      const have = already[0]?.n ?? 0;
      if (have + qty > supplied) {
        throw new Error(
          `Invoice line covers ${supplied} bale(s); ${have} already received. ` +
            `Receiving ${qty} more would exceed the invoice.`,
        );
      }
    }

    // Continue the numbering for this line rather than restarting at 1.
    const existing = await sql<{ n: number }>`
      select count(*)::int as n from stock_units where invoice_line_id = ${line.id}
    `;
    let seq = existing[0]?.n ?? 0;

    const created: string[] = [];
    for (let i = 0; i < qty; i += 1) {
      seq += 1;
      const unitNumber = `${line.invoice_number}-${line.item_code}-${String(seq).padStart(3, "0")}`;
      await sql`
        insert into stock_units (
          unit_number, invoice_line_id, centre_id, weight_kg, status, received_by, notes
        ) values (
          ${unitNumber}, ${line.id}, ${data.centreId}, ${weightEach},
          'at_centre', ${me.displayName}, ${data.notes?.trim() || null}
        )
      `;
      created.push(unitNumber);
    }

    await writeAudit("stock", String(line.id), "received", me, {
      invoice_number: line.invoice_number,
      item_code: line.item_code,
      centre: centre[0].code,
      quantity: qty,
      weight_kg_each: weightEach,
      units: created,
    });

    return { created: created.length, first: created[0], last: created[created.length - 1] };
  });

/**
 * Move units from their centre to a shop, recording the inland freight that
 * movement actually cost. Freight is spread across the transferred weight and
 * carried on each unit, so a Goroka bale ends up costing more than a Lae bale
 * off the very same invoice line — which is the truth.
 */
export const transferStock = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      unitIds: number[];
      toBranchId: number;
      freightAmount?: number;
      reference?: string;
      notes?: string;
    }) => d,
  )
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canManageStock(me.role)) {
      throw new Error("Only accounts, procurement, managers or administrators can transfer stock.");
    }
    const ids = [...new Set((data.unitIds ?? []).map(Number).filter(Number.isFinite))];
    if (!ids.length) throw new Error("Select at least one stock unit to transfer.");

    const sql = await getSql();
    const branch = await sql<{ id: number; name: string; centre_id: number; centre_code: string }>`
      select b.id, b.name, b.centre_id, c.code as centre_code
      from branches b join centres c on c.id = b.centre_id
      where b.id = ${data.toBranchId} and b.active
    `;
    if (!branch[0]) throw new Error("Destination shop not found.");

    type UnitRow = {
      id: number;
      unit_number: string;
      centre_id: number;
      weight_kg: string;
      status: string;
      freight_per_kg: string;
    };
    // Fetched one at a time rather than with `= any($1)`: array parameters are
    // the kind of thing that behaves differently across drivers, and a transfer
    // batch is small enough that the extra round trips cost nothing.
    const units: UnitRow[] = [];
    for (const id of ids) {
      const row = await sql<UnitRow>`
        select id, unit_number, centre_id, weight_kg::text, status, freight_per_kg::text
        from stock_units where id = ${id}
      `;
      if (row[0]) units.push(row[0]);
    }
    if (units.length !== ids.length) throw new Error("One or more stock units no longer exist.");

    const wrongStatus = units.filter((u) => u.status !== "at_centre");
    if (wrongStatus.length) {
      throw new Error(
        `Not at a centre: ${wrongStatus.map((u) => u.unit_number).join(", ")}. ` +
          `Only stock still held at a centre can be transferred.`,
      );
    }
    // A shop may only be supplied by the centre that serves it.
    const foreign = units.filter((u) => u.centre_id !== branch[0]!.centre_id);
    if (foreign.length) {
      throw new Error(
        `${branch[0].name} is served by ${branch[0].centre_code} Centre, but ` +
          `${foreign.length} selected unit(s) are held at a different centre.`,
      );
    }

    const totalWeight = units.reduce((a, u) => a + num(u.weight_kg), 0);
    const freightAmount = Math.max(0, num(data.freightAmount));
    if (freightAmount > 0 && !(totalWeight > 0)) {
      throw new Error("Cannot spread freight — selected units have no weight.");
    }
    const freightPerKg = totalWeight > 0 ? round4(freightAmount / totalWeight) : 0;

    for (const u of units) {
      // Add to any freight already carried, so a multi-leg move accumulates.
      const carried = round4(num(u.freight_per_kg) + freightPerKg);
      await sql`
        update stock_units
           set branch_id = ${data.toBranchId}, status = 'at_shop', freight_per_kg = ${carried}
         where id = ${u.id}
      `;
      await sql`
        insert into stock_transfers (
          stock_unit_id, from_centre_id, to_branch_id, freight_amount, freight_per_kg,
          reference, notes, transferred_by
        ) values (
          ${u.id}, ${u.centre_id}, ${data.toBranchId},
          ${round4(freightPerKg * num(u.weight_kg))}, ${freightPerKg},
          ${data.reference?.trim() || null}, ${data.notes?.trim() || null}, ${me.displayName}
        )
      `;
    }

    await writeAudit("stock", String(data.toBranchId), "transferred", me, {
      to_branch: branch[0].name,
      units: units.map((u) => u.unit_number),
      total_weight_kg: totalWeight,
      freight_amount: freightAmount,
      freight_per_kg: freightPerKg,
      reference: data.reference ?? null,
    });

    return {
      moved: units.length,
      totalWeight,
      freightPerKg,
      branch: branch[0].name,
    };
  });
