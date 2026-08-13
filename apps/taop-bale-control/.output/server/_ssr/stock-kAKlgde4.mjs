import { i as createServerFn } from "./ssr.mjs";
import { t as authMiddleware } from "./middleware-CBM2NVur.mjs";
import { f as canManageStock } from "./types-CGTOEDmO.mjs";
import { r as getSql } from "./db-BMRa4X-4.mjs";
import { t as createServerRpc } from "./createServerRpc-CcvdN_gc.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/stock-kAKlgde4.js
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
async function requireProfile(userId) {
	const rows = await (await getSql())`
    select user_id, email, display_name, role, active
    from app_profiles where user_id = ${userId} limit 1
  `;
	if (!rows[0] || !rows[0].active) throw new Error("No active TAOP profile for this user. Contact an administrator.");
	const r = rows[0];
	return {
		userId: r.user_id,
		email: r.email,
		displayName: r.display_name,
		role: r.role,
		active: r.active
	};
}
async function writeAudit(entityType, entityId, action, actor, details) {
	await (await getSql())`
    insert into audit_log (entity_type, entity_id, action, actor_user_id, actor_name, details)
    values (
      ${entityType}, ${entityId}, ${action},
      ${actor?.userId ?? null}, ${actor?.displayName ?? null}, ${JSON.stringify(details)}
    )
  `;
}
var num = (v) => Number(v ?? 0);
var round4 = (v) => Math.round(v * 1e4) / 1e4;
var listCentres_createServerFn_handler = createServerRpc({
	id: "3fd16b8932eaf03da138867d4749770912e6c5f8741a23ff30f93e9386b11f47",
	name: "listCentres",
	filename: "src/lib/taop/stock.ts"
}, (opts) => listCentres.__executeServer(opts));
var listCentres = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listCentres_createServerFn_handler, async () => {
	return (await getSql())`
      select id, code, name, notes from centres where active order by code
    `;
});
var listBranchesWithCentre_createServerFn_handler = createServerRpc({
	id: "95dc78c194096f9bb1070ff3b24cd11d242e0dd0a6535a093a45c30a263b098a",
	name: "listBranchesWithCentre",
	filename: "src/lib/taop/stock.ts"
}, (opts) => listBranchesWithCentre.__executeServer(opts));
var listBranchesWithCentre = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listBranchesWithCentre_createServerFn_handler, async () => {
	return (await getSql())`
      select b.id, b.name, b.slug, b.centre_id, c.code as centre_code, c.name as centre_name
      from branches b join centres c on c.id = b.centre_id
      where b.active order by c.code, b.name
    `;
});
var listCentreStock_createServerFn_handler = createServerRpc({
	id: "e109226ea64b8549310cdbb8c4d65b4184e88e7bf04c1c390b95620b1e4eec03",
	name: "listCentreStock",
	filename: "src/lib/taop/stock.ts"
}, (opts) => listCentreStock.__executeServer(opts));
var listCentreStock = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listCentreStock_createServerFn_handler, async () => {
	return (await getSql())`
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
var listCentreUnits_createServerFn_handler = createServerRpc({
	id: "1dc571b30747e50869ad683e27d5108ffb1a1452006e522e2efdc627ec2f7270",
	name: "listCentreUnits",
	filename: "src/lib/taop/stock.ts"
}, (opts) => listCentreUnits.__executeServer(opts));
var listCentreUnits = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(listCentreUnits_createServerFn_handler, async ({ data }) => {
	const rows = await (await getSql())`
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
var listShopStock_createServerFn_handler = createServerRpc({
	id: "7e1a70458d2e7c807d501a1ba32c6cdc30785b10dad669556208ba9b7de75907",
	name: "listShopStock",
	filename: "src/lib/taop/stock.ts"
}, (opts) => listShopStock.__executeServer(opts));
var listShopStock = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listShopStock_createServerFn_handler, async () => {
	return (await getSql())`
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
var listPricingOptions_createServerFn_handler = createServerRpc({
	id: "410e6c14b18e6304bfe616973f560f3c3be07b6e26d1c1f588dafcd520afdfdc",
	name: "listPricingOptions",
	filename: "src/lib/taop/stock.ts"
}, (opts) => listPricingOptions.__executeServer(opts));
var listPricingOptions = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(listPricingOptions_createServerFn_handler, async ({ data }) => {
	const sql = await getSql();
	const counts = await sql`
      select u.invoice_line_id, count(*)::int as units
      from stock_units u join branches b on b.id = u.branch_id
      where u.status = 'at_shop' and b.name = ${data.branch}
      group by u.invoice_line_id
    `;
	const available = new Map(counts.map((c) => [c.invoice_line_id, c.units]));
	return (await sql`
      select l.id, l.item_code, l.description, l.bale_weight_kg::text,
             l.unit_cost::text, l.effective_date::text,
             i.invoice_number, s.name as supplier_name
      from invoice_lines l
      join invoices i on i.id = l.invoice_id
      join suppliers s on s.id = i.supplier_id
      order by l.item_code, l.effective_date desc
    `).map((l) => ({
		invoiceLineId: l.id,
		itemCode: l.item_code,
		description: l.description,
		baleWeightKg: l.bale_weight_kg == null ? null : Number(l.bale_weight_kg),
		unitCost: Number(l.unit_cost),
		effectiveDate: l.effective_date,
		invoiceNumber: l.invoice_number,
		supplierName: l.supplier_name,
		unitsAvailable: available.get(l.id) ?? 0
	})).sort((a, b) => b.unitsAvailable - a.unitsAvailable || a.itemCode.localeCompare(b.itemCode) || b.effectiveDate.localeCompare(a.effectiveDate));
});
var nextBaleNumber_createServerFn_handler = createServerRpc({
	id: "c0ee26f327a606fe6f0ddcbe33f47d27a9bb5b5b03824c0da6eae5731248cce1",
	name: "nextBaleNumber",
	filename: "src/lib/taop/stock.ts"
}, (opts) => nextBaleNumber.__executeServer(opts));
var nextBaleNumber = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(nextBaleNumber_createServerFn_handler, async ({ data }) => {
	const rows = await (await getSql())`
      select bale_number from bales
      where branch = ${data.branch} and process_date = ${data.processDate}::date
    `;
	const highest = rows.reduce((max, r) => {
		const n = parseInt(String(r.bale_number).replace(/\D/g, ""), 10);
		return Number.isFinite(n) && n > max ? n : max;
	}, 0);
	return {
		next: String(highest + 1).padStart(2, "0"),
		usedToday: rows.length
	};
});
var listTransfers_createServerFn_handler = createServerRpc({
	id: "78b6b3c9996b6eb2e0689231422479f8f211f631aa78c9a1273243e6e17d2b31",
	name: "listTransfers",
	filename: "src/lib/taop/stock.ts"
}, (opts) => listTransfers.__executeServer(opts));
var listTransfers = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listTransfers_createServerFn_handler, async () => {
	return (await getSql())`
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
var receiveStock_createServerFn_handler = createServerRpc({
	id: "af34063e27146800f0bb77bb9a9a269855cb5af51711b49694f214935ef7e7b9",
	name: "receiveStock",
	filename: "src/lib/taop/stock.ts"
}, (opts) => receiveStock.__executeServer(opts));
var receiveStock = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(receiveStock_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canManageStock(me.role)) throw new Error("Only accounts, procurement, managers or administrators can receive stock.");
	const qty = Math.floor(Number(data.quantity));
	if (!Number.isFinite(qty) || qty < 1) throw new Error("Quantity must be at least 1.");
	if (qty > 500) throw new Error("Refusing to create more than 500 units in one go.");
	const sql = await getSql();
	const line = (await sql`
      select l.id, l.item_code, l.bale_weight_kg::text, l.invoice_id,
             i.invoice_number, l.quantity_supplied::text
      from invoice_lines l join invoices i on i.id = l.invoice_id
      where l.id = ${data.invoiceLineId}
    `)[0];
	if (!line) throw new Error("Invoice cost line not found.");
	const weightEach = num(data.weightKgEach) || num(line.bale_weight_kg);
	if (!(weightEach > 0)) throw new Error("No bale weight on this invoice line — set a weight before receiving stock.");
	const centre = await sql`
      select id, code from centres where id = ${data.centreId} and active
    `;
	if (!centre[0]) throw new Error("Inventory centre not found.");
	const supplied = line.quantity_supplied != null ? num(line.quantity_supplied) : null;
	if (supplied != null && supplied > 0) {
		const have = (await sql`
        select count(*)::int as n from stock_units where invoice_line_id = ${line.id}
      `)[0]?.n ?? 0;
		if (have + qty > supplied) throw new Error(`Invoice line covers ${supplied} bale(s); ${have} already received. Receiving ${qty} more would exceed the invoice.`);
	}
	let seq = (await sql`
      select count(*)::int as n from stock_units where invoice_line_id = ${line.id}
    `)[0]?.n ?? 0;
	const created = [];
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
		units: created
	});
	return {
		created: created.length,
		first: created[0],
		last: created[created.length - 1]
	};
});
var transferStock_createServerFn_handler = createServerRpc({
	id: "55b45305e09800d645263dd3a76c9563238bd3a69eacf6b11f1481ff3843fa91",
	name: "transferStock",
	filename: "src/lib/taop/stock.ts"
}, (opts) => transferStock.__executeServer(opts));
var transferStock = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(transferStock_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canManageStock(me.role)) throw new Error("Only accounts, procurement, managers or administrators can transfer stock.");
	const ids = [...new Set((data.unitIds ?? []).map(Number).filter(Number.isFinite))];
	if (!ids.length) throw new Error("Select at least one stock unit to transfer.");
	const sql = await getSql();
	const branch = await sql`
      select b.id, b.name, b.centre_id, c.code as centre_code
      from branches b join centres c on c.id = b.centre_id
      where b.id = ${data.toBranchId} and b.active
    `;
	if (!branch[0]) throw new Error("Destination shop not found.");
	const units = [];
	for (const id of ids) {
		const row = await sql`
        select id, unit_number, centre_id, weight_kg::text, status, freight_per_kg::text
        from stock_units where id = ${id}
      `;
		if (row[0]) units.push(row[0]);
	}
	if (units.length !== ids.length) throw new Error("One or more stock units no longer exist.");
	const wrongStatus = units.filter((u) => u.status !== "at_centre");
	if (wrongStatus.length) throw new Error(`Not at a centre: ${wrongStatus.map((u) => u.unit_number).join(", ")}. Only stock still held at a centre can be transferred.`);
	const foreign = units.filter((u) => u.centre_id !== branch[0].centre_id);
	if (foreign.length) throw new Error(`${branch[0].name} is served by ${branch[0].centre_code} Centre, but ${foreign.length} selected unit(s) are held at a different centre.`);
	const totalWeight = units.reduce((a, u) => a + num(u.weight_kg), 0);
	const freightAmount = Math.max(0, num(data.freightAmount));
	if (freightAmount > 0 && !(totalWeight > 0)) throw new Error("Cannot spread freight — selected units have no weight.");
	const freightPerKg = totalWeight > 0 ? round4(freightAmount / totalWeight) : 0;
	for (const u of units) {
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
		reference: data.reference ?? null
	});
	return {
		moved: units.length,
		totalWeight,
		freightPerKg,
		branch: branch[0].name
	};
});
//#endregion
export { listBranchesWithCentre_createServerFn_handler, listCentreStock_createServerFn_handler, listCentreUnits_createServerFn_handler, listCentres_createServerFn_handler, listPricingOptions_createServerFn_handler, listShopStock_createServerFn_handler, listTransfers_createServerFn_handler, nextBaleNumber_createServerFn_handler, receiveStock_createServerFn_handler, transferStock_createServerFn_handler };
