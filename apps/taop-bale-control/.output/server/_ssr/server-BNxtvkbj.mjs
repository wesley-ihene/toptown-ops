import { i as createServerFn } from "./ssr.mjs";
import { t as authMiddleware } from "./middleware-CBM2NVur.mjs";
import { a as suggestDecision, i as selectPolicy, n as calculateGp, o as unitCostFromLine, t as buildWhatsAppMessage } from "./gp-CHeo_wqJ.mjs";
import { _ as canSeeCost, b as isReleaseDecision, d as canManageRules, g as canSeeAllBranches, h as canRecheck, l as canApprove, m as canProcessBales, n as DECISIONS, p as canManageUsers, u as canManageInvoices, v as isHoldDecision, y as isRejectDecision } from "./types-CkWEYnMk.mjs";
import { r as getSql } from "./db-BMRa4X-4.mjs";
import { t as createServerRpc } from "./createServerRpc-CcvdN_gc.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/server-BNxtvkbj.js
function mapProfile(r) {
	return {
		userId: r.user_id,
		email: r.email,
		displayName: r.display_name,
		role: r.role,
		branch: r.branch ?? null,
		active: r.active
	};
}
async function requireProfile(userId) {
	const rows = await (await getSql())`
    select user_id, email, display_name, role, branch, active
    from app_profiles where user_id = ${userId} limit 1
  `;
	if (!rows[0] || !rows[0].active) throw new Error("No active TAOP profile for this user. Contact an administrator.");
	return mapProfile(rows[0]);
}
async function writeAudit(entityType, entityId, action, actor, details) {
	await (await getSql())`
    insert into audit_log (entity_type, entity_id, action, actor_user_id, actor_name, details)
    values (
      ${entityType},
      ${entityId},
      ${action},
      ${actor?.userId ?? null},
      ${actor?.displayName ?? null},
      ${JSON.stringify(details ?? {})}
    )
  `;
}
function num(v) {
	if (typeof v === "number") return v;
	if (typeof v === "string") return Number(v);
	return Number(v ?? 0);
}
/**
* Two-tier A Grade (SOP 26 July 2026): the reduced-price portion (colour-faded,
* old-fashion, oversized, slow-moving — e.g. K8 instead of K12) must be a
* subset of the A Grade totals. Items stay A Grade; they are never moved to B.
*/
function validateAReducedSplit(data) {
	const rq = data.aReducedQty ?? 0;
	const rv = data.aReducedValue ?? 0;
	if (rq < 0 || rv < 0) throw new Error("Reduced A Grade quantity/value cannot be negative.");
	if (rq > data.aQty) throw new Error("Reduced A Grade qty cannot exceed total A Grade qty.");
	if (rv > data.aValue) throw new Error("Reduced A Grade value cannot exceed total A Grade value.");
}
var DEMO_USERS = [
	{
		email: "clerk@taop.local",
		password: "demo1234",
		name: "Pricing Clerk",
		role: "pricing_clerk"
	},
	{
		email: "supervisor@taop.local",
		password: "demo1234",
		name: "Floor Supervisor",
		role: "supervisor"
	},
	{
		email: "manager@taop.local",
		password: "demo1234",
		name: "Operations Manager",
		role: "manager"
	},
	{
		email: "accounts@taop.local",
		password: "demo1234",
		name: "Accounts Officer",
		role: "accounts"
	},
	{
		email: "procurement@taop.local",
		password: "demo1234",
		name: "Procurement Lead",
		role: "procurement"
	},
	{
		email: "admin@taop.local",
		password: "demo1234",
		name: "System Admin",
		role: "administrator"
	}
];
var bootstrapTaop_createServerFn_handler = createServerRpc({
	id: "63a96fe28646b8b047c6605988075d6a0751143357f857374f58b4db552ce2c3",
	name: "bootstrapTaop",
	filename: "src/lib/taop/server.ts"
}, (opts) => bootstrapTaop.__executeServer(opts));
var bootstrapTaop = createServerFn({ method: "POST" }).handler(bootstrapTaop_createServerFn_handler, async () => {
	const sql = await getSql();
	if ((await sql`
    select value from seed_meta where key = 'demo_data' limit 1
  `)[0]?.value === "1") return {
		ok: true,
		seeded: false
	};
	const { auth } = await import("./server-D7pvzazw.mjs").then((n) => n.r);
	for (const u of DEMO_USERS) {
		let userId = (await sql`
      select id from "user" where email = ${u.email} limit 1
    `)[0]?.id;
		if (!userId) try {
			userId = (await auth.api.signUpEmail({ body: {
				email: u.email,
				password: u.password,
				name: u.name
			} })).user?.id;
		} catch {
			userId = (await sql`
          select id from "user" where email = ${u.email} limit 1
        `)[0]?.id;
		}
		if (!userId) continue;
		await sql`
      insert into app_profiles (user_id, email, display_name, role, active)
      values (${userId}, ${u.email}, ${u.name}, ${u.role}, true)
      on conflict (user_id) do update set
        email = excluded.email,
        display_name = excluded.display_name,
        role = excluded.role,
        active = true
    `;
	}
	if ((await sql`
    select value from seed_meta where key = 'demo_data' limit 1
  `)[0]?.value === "1") return {
		ok: true,
		seeded: false
	};
	const sup = await sql`
    insert into suppliers (name, code, notes)
    values
      ('Pacific Bulk Apparel', 'PBA', 'Primary mixed clothing supplier'),
      ('Ocean Trade Textiles', 'OTT', 'Premium graded stock'),
      ('Island Import Co', 'IIC', 'Secondary source — variable quality')
    returning id
  `;
	let pbaId = sup[0]?.id;
	let ottId = sup[1]?.id;
	let iicId = sup[2]?.id;
	if (!ottId || !iicId) {
		const all = await sql`select id, code from suppliers`;
		pbaId = all.find((s) => s.code === "PBA")?.id ?? pbaId;
		ottId = all.find((s) => s.code === "OTT")?.id ?? ottId;
		iicId = all.find((s) => s.code === "IIC")?.id ?? iicId;
	}
	const inv1 = await sql`
    insert into invoices (supplier_id, invoice_number, invoice_date, shipment_ref, container_ref, evidence_note, created_by)
    values (${pbaId}, 'INV-2026-0412', '2026-07-12', 'SHP-M6-JUL', 'MSCU-88421', 'Scanned invoice on file', 'seed')
    returning id
  `;
	const inv2 = await sql`
    insert into invoices (supplier_id, invoice_number, invoice_date, shipment_ref, container_ref, evidence_note, created_by)
    values (${pbaId}, 'INV-2026-0488', '2026-07-28', 'SHP-M6-AUG', 'MSCU-90112', 'Updated pricing schedule', 'seed')
    returning id
  `;
	const inv3 = await sql`
    insert into invoices (supplier_id, invoice_number, invoice_date, shipment_ref, container_ref, evidence_note, created_by)
    values (${ottId}, 'OTT-7781', '2026-07-20', 'SHP-PREM-01', 'HLCU-55201', 'Premium lot', 'seed')
    returning id
  `;
	await sql`
    insert into invoice_lines (
      invoice_id, item_code, bale_weight_kg, normal_price, discounted_price,
      gst_status, freight_adjustment, landed_cost_adjustment, effective_date, unit_cost, notes
    ) values
    (${inv1[0].id}, 'M6PKP', 45, 28.00, 24.50, 'inclusive', 1.20, 0.80, '2026-07-12', 26.50, 'July shipment rate'),
    (${inv1[0].id}, 'M8DEN', 50, 32.00, 29.00, 'inclusive', 1.00, 0.50, '2026-07-12', 30.50, null),
    (${inv2[0].id}, 'M6PKP', 45, 30.00, 27.00, 'inclusive', 1.40, 0.90, '2026-07-28', 29.30, 'August price increase'),
    (${inv2[0].id}, 'W4MIX', 40, 22.00, 19.50, 'exclusive', 1.10, 0.60, '2026-07-28', 21.20, null),
    (${inv3[0].id}, 'K2KID', 35, 26.00, 23.00, 'inclusive', 0.90, 0.40, '2026-07-20', 24.30, 'Kids premium')
  `;
	await sql`
    insert into gp_policies (name, shipment_ref, item_code, strong_min, approved_min, review_min, special_min, active, notes)
    values
      ('Standard release policy', null, null, 40, 30, 25, null, true, 'TopTown SOP: 40% GP target; below 40% can be acceptable at management discretion (e.g. Mix Clothing UCL New Quality)'),
      ('SHP-PREM-01 management control', 'SHP-PREM-01', null, 50, 50, 40, 50, true, 'Management imposed 50% GP minimum on premium shipment')
  `;
	const lines = await sql`
    select id, item_code, unit_cost::text, invoice_id from invoice_lines order by id
  `;
	const m6jul = lines.find((l) => l.item_code === "M6PKP" && num(l.unit_cost) === 26.5);
	const m6aug = lines.find((l) => l.item_code === "M6PKP" && num(l.unit_cost) === 29.3);
	const m8 = lines.find((l) => l.item_code === "M8DEN");
	const k2 = lines.find((l) => l.item_code === "K2KID");
	async function seedBale(opts) {
		const gp = calculateGp(opts.grades, opts.unitCost, opts.weight);
		const policies = await loadPolicies();
		const inv = await sql`
      select i.shipment_ref from invoice_lines il
      join invoices i on i.id = il.invoice_id
      where il.id = ${opts.lineId}
    `;
		const policy = selectPolicy(policies, {
			shipmentRef: inv[0]?.shipment_ref,
			itemCode: opts.item
		});
		const suggested = suggestDecision(gp.gpPct, policy, !!opts.quality);
		const decision = opts.decision ?? suggested.decision;
		const status = opts.status ?? (isReleaseDecision(decision) ? opts.approve ? "approved" : "hold" : isRejectDecision(decision) ? "rejected" : "hold");
		const bid = (await sql`
      insert into bales (
        bale_number, branch, process_date, item_code, weight_kg, invoice_line_id,
        quality_notes, pricer_name, status, release_type, is_quality_exception,
        current_version, created_by
      ) values (
        ${opts.number}, ${opts.branch}, ${opts.date}, ${opts.item}, ${opts.weight}, ${opts.lineId},
        ${opts.quality ? "Disputed quality — photos attached" : null},
        ${opts.pricer}, ${status}, ${opts.releaseType ?? null}, ${!!opts.quality},
        1, 'seed'
      ) returning id
    `)[0].id;
		const ver = await sql`
      insert into bale_versions (
        bale_id, version, a_qty, a_value, b_qty, b_value, c_qty, c_value,
        total_qty, total_sales, cost_total, gp_amount, gp_pct, a_pct, b_pct, c_pct,
        suggested_decision, decision, decision_reason, is_quality_exception,
        submitted_by, approved_by, approved_at, is_latest_approved, notes
      ) values (
        ${bid}, 1,
        ${opts.grades.aQty}, ${opts.grades.aValue},
        ${opts.grades.bQty}, ${opts.grades.bValue},
        ${opts.grades.cQty}, ${opts.grades.cValue},
        ${gp.totalQty}, ${gp.totalSales}, ${gp.costTotal}, ${gp.gpAmount}, ${gp.gpPct},
        ${gp.aPct}, ${gp.bPct}, ${gp.cPct},
        ${suggested.decision}, ${decision}, ${suggested.message}, ${!!opts.quality},
        'seed',
        ${opts.approve ? "seed-manager" : null},
        ${opts.approve ? (/* @__PURE__ */ new Date()).toISOString() : null},
        ${!!opts.approve && isReleaseDecision(decision)},
        ${suggested.message}
      ) returning id
    `;
		if (opts.approve && isReleaseDecision(decision) && opts.releaseType) {
			await sql`
        update bales set status = 'released', release_type = ${opts.releaseType} where id = ${bid}
      `;
			await sql`
        insert into releases (bale_id, version_id, approved_by, release_type, quantity, sales_value, rail_allocation, store_allocation)
        values (${bid}, ${ver[0].id}, 'seed-manager', ${opts.releaseType}, ${gp.totalQty}, ${gp.totalSales}, 'Rail A — Waigani', ${opts.branch})
      `;
		}
	}
	await seedBale({
		number: "03",
		branch: "POM – Waigani",
		date: "2026-08-01",
		item: "M6PKP",
		weight: 45,
		lineId: m6jul.id,
		unitCost: num(m6jul.unit_cost),
		grades: {
			aQty: 120,
			aValue: 2100,
			bQty: 80,
			bValue: 720,
			cQty: 30,
			cValue: 211
		},
		pricer: "Clerk A",
		status: "released",
		decision: "RELEASE_APPROVED",
		releaseType: "normal",
		approve: true
	});
	await seedBale({
		number: "04",
		branch: "POM – Waigani",
		date: "2026-08-02",
		item: "M6PKP",
		weight: 45,
		lineId: m6aug.id,
		unitCost: num(m6aug.unit_cost),
		grades: {
			aQty: 90,
			aValue: 1620,
			bQty: 70,
			bValue: 560,
			cQty: 40,
			cValue: 240
		},
		pricer: "Clerk A",
		status: "hold",
		decision: "HOLD_RECHECK_PRICING"
	});
	await seedBale({
		number: "05",
		branch: "Lae – Malaita Street",
		date: "2026-08-02",
		item: "M8DEN",
		weight: 50,
		lineId: m8.id,
		unitCost: num(m8.unit_cost),
		grades: {
			aQty: 100,
			aValue: 2400,
			bQty: 60,
			bValue: 720,
			cQty: 20,
			cValue: 160
		},
		pricer: "Clerk B",
		status: "approved",
		decision: "RELEASE_APPROVED_WITH_CONTROL",
		releaseType: "controlled",
		approve: true
	});
	await seedBale({
		number: "06",
		branch: "POM – Waigani",
		date: "2026-08-03",
		item: "K2KID",
		weight: 35,
		lineId: k2.id,
		unitCost: num(k2.unit_cost),
		grades: {
			aQty: 40,
			aValue: 720,
			bQty: 50,
			bValue: 500,
			cQty: 45,
			cValue: 270
		},
		pricer: "Clerk A",
		quality: true,
		status: "hold",
		decision: "HOLD_QUALITY_ISSUE"
	});
	await writeAudit("system", "seed", "demo_data_seeded", null, { bales: 4 });
	await sql`
    insert into seed_meta (key, value) values ('demo_data', '1')
    on conflict (key) do update set value = '1', updated_at = now()
  `;
	return {
		ok: true,
		seeded: true
	};
});
async function loadPolicies() {
	return (await (await getSql())`select * from gp_policies order by id`).map((r) => ({
		id: r.id,
		name: r.name,
		shipmentRef: r.shipment_ref,
		itemCode: r.item_code,
		strongMin: num(r.strong_min),
		approvedMin: num(r.approved_min),
		reviewMin: num(r.review_min),
		specialMin: r.special_min == null ? null : num(r.special_min),
		active: r.active
	}));
}
var getMyProfile_createServerFn_handler = createServerRpc({
	id: "dcae307be83f5ff81f280f37e2e31233a235b95f038dcbb2ba4ba5974aab0dd5",
	name: "getMyProfile",
	filename: "src/lib/taop/server.ts"
}, (opts) => getMyProfile.__executeServer(opts));
var getMyProfile = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(getMyProfile_createServerFn_handler, async ({ context }) => {
	const sql = await getSql();
	const existing = await sql`
      select user_id, email, display_name, role, active
      from app_profiles where user_id = ${context.userId} limit 1
    `;
	if (existing[0]) return mapProfile(existing[0]);
	const u = (await sql`
      select id, email, name from "user" where id = ${context.userId} limit 1
    `)[0];
	if (!u) throw new Error("User not found");
	const byEmail = await sql`
      select user_id, email, display_name, role, active
      from app_profiles where email = ${u.email} limit 1
    `;
	if (byEmail[0]) {
		await sql`
        update app_profiles set user_id = ${context.userId}
        where email = ${u.email}
      `;
		return {
			userId: context.userId,
			email: u.email,
			displayName: byEmail[0].display_name,
			role: byEmail[0].role,
			active: byEmail[0].active
		};
	}
	await sql`
      insert into app_profiles (user_id, email, display_name, role, active)
      values (${context.userId}, ${u.email}, ${u.name || u.email}, 'pricing_clerk', true)
    `;
	return {
		userId: context.userId,
		email: u.email,
		displayName: u.name || u.email,
		role: "pricing_clerk",
		active: true
	};
});
var listProfiles_createServerFn_handler = createServerRpc({
	id: "f8987121515ae444e56957a10f8c54ddb5bcc13043661692b26190145d8ffa9d",
	name: "listProfiles",
	filename: "src/lib/taop/server.ts"
}, (opts) => listProfiles.__executeServer(opts));
var listProfiles = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listProfiles_createServerFn_handler, async ({ context }) => {
	const me = await requireProfile(context.userId);
	if (!canManageUsers(me.role) && me.role !== "manager") throw new Error("Not authorized to list users");
	return (await (await getSql())`
      select user_id, email, display_name, role, active, branch
      from app_profiles order by role, display_name
    `).map((r) => ({
		...mapProfile(r),
		branch: r.branch ?? null
	}));
});
var listPricers_createServerFn_handler = createServerRpc({
	id: "6a7ba2fb28aa1c4e817344d35d66ff132d02ebd12a2d049494230e981b0102ba",
	name: "listPricers",
	filename: "src/lib/taop/server.ts"
}, (opts) => listPricers.__executeServer(opts));
var listPricers = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d ?? {}).handler(listPricers_createServerFn_handler, async ({ context, data }) => {
	await requireProfile(context.userId);
	const rows = await (await getSql())`
      select display_name, role, branch from app_profiles
      where active and role in ('pricing_clerk', 'supervisor', 'manager', 'administrator')
      order by display_name
    `;
	const branch = data.branch?.trim();
	return rows.filter((r) => !branch || !r.branch || r.branch === branch).map((r) => r.display_name);
});
var updateProfileBranch_createServerFn_handler = createServerRpc({
	id: "a2da52706544b014b4e3f9119b65c69ba071e7d4c860da9d92592c1fb71a8573",
	name: "updateProfileBranch",
	filename: "src/lib/taop/server.ts"
}, (opts) => updateProfileBranch.__executeServer(opts));
var updateProfileBranch = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(updateProfileBranch_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canManageUsers(me.role) && me.role !== "manager") throw new Error("Not authorized to assign shops");
	const branch = data.branch?.trim() || null;
	await (await getSql())`update app_profiles set branch = ${branch} where user_id = ${data.userId}`;
	await writeAudit("profile", data.userId, "branch_changed", me, { branch });
	return { ok: true };
});
var updateProfileRole_createServerFn_handler = createServerRpc({
	id: "1341fb0ff1ada7b91ff7c2044be04c460b99acb1602031c9d2655a27fe648514",
	name: "updateProfileRole",
	filename: "src/lib/taop/server.ts"
}, (opts) => updateProfileRole.__executeServer(opts));
var updateProfileRole = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(updateProfileRole_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canManageUsers(me.role)) throw new Error("Administrator only");
	await (await getSql())`
      update app_profiles set role = ${data.role} where user_id = ${data.userId}
    `;
	await writeAudit("profile", data.userId, "role_changed", me, { role: data.role });
	return { ok: true };
});
var getDashboard_createServerFn_handler = createServerRpc({
	id: "b8f94091683e30ff43dc84118a74ba84e5623c8904a81d6273470baf5ed346d2",
	name: "getDashboard",
	filename: "src/lib/taop/server.ts"
}, (opts) => getDashboard.__executeServer(opts));
var getDashboard = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(getDashboard_createServerFn_handler, async ({ context }) => {
	const me = await requireProfile(context.userId);
	const sql = await getSql();
	const seeCost = canSeeCost(me.role);
	const statusCounts = await sql`
      select status, count(*)::int as n from bales group by status
    `;
	const daily = await sql`
      select b.process_date::text as process_date,
        count(distinct b.id)::int as bales,
        coalesce(sum(v.total_qty), 0)::text as qty,
        coalesce(sum(v.total_sales), 0)::text as sales
      from bales b
      join bale_versions v on v.bale_id = b.id
        and (
          (v.is_latest_approved = true)
          or (v.version = b.current_version and not exists (
            select 1 from bale_versions x where x.bale_id = b.id and x.is_latest_approved = true
          ))
        )
      group by b.process_date
      order by b.process_date desc
      limit 14
    `;
	const byCategory = await sql`
      select b.item_code,
        count(*)::int as bales,
        coalesce(avg(v.gp_pct), 0)::text as avg_gp,
        coalesce(sum(v.total_sales), 0)::text as sales,
        coalesce(sum(v.cost_total), 0)::text as cost
      from bales b
      join bale_versions v on v.bale_id = b.id and (
        v.is_latest_approved = true
        or (v.version = b.current_version and not exists (
          select 1 from bale_versions x where x.bale_id = b.id and x.is_latest_approved = true
        ))
      )
      group by b.item_code
      order by b.item_code
    `;
	const byBranch = await sql`
      select b.branch,
        count(*)::int as bales,
        coalesce(avg(v.gp_pct), 0)::text as avg_gp,
        coalesce(sum(v.total_sales), 0)::text as sales
      from bales b
      join bale_versions v on v.bale_id = b.id and (
        v.is_latest_approved = true
        or (v.version = b.current_version and not exists (
          select 1 from bale_versions x where x.bale_id = b.id and x.is_latest_approved = true
        ))
      )
      group by b.branch
      order by b.branch
    `;
	const holds = await sql`
      select b.id, b.bale_number, b.item_code, b.status, v.gp_pct::text
      from bales b
      join bale_versions v on v.bale_id = b.id and v.version = b.current_version
      where b.status in ('hold', 'submitted')
      order by b.id desc
      limit 10
    `;
	const quality = await sql`
      select count(*)::int as n from bales where is_quality_exception = true
    `;
	const weekly = {
		costInvested: 0,
		salesReleased: 0,
		expectedGp: 0
	};
	if (seeCost) {
		const w = await sql`
        select
          coalesce(sum(v.cost_total), 0)::text as cost,
          coalesce(sum(case when b.status in ('approved','released') then v.total_sales else 0 end), 0)::text as sales,
          coalesce(sum(case when b.status in ('approved','released') then v.gp_amount else 0 end), 0)::text as gp
        from bales b
        join bale_versions v on v.bale_id = b.id and (
          v.is_latest_approved = true
          or (v.version = b.current_version and not exists (
            select 1 from bale_versions x where x.bale_id = b.id and x.is_latest_approved = true
          ))
        )
      `;
		weekly.costInvested = num(w[0]?.cost);
		weekly.salesReleased = num(w[0]?.sales);
		weekly.expectedGp = num(w[0]?.gp);
	} else weekly.salesReleased = num((await sql`
        select coalesce(sum(case when b.status in ('approved','released') then v.total_sales else 0 end), 0)::text as sales
        from bales b
        join bale_versions v on v.bale_id = b.id and (
          v.is_latest_approved = true
          or (v.version = b.current_version and not exists (
            select 1 from bale_versions x where x.bale_id = b.id and x.is_latest_approved = true
          ))
        )
      `)[0]?.sales);
	return {
		profile: me,
		canSeeCost: seeCost,
		statusCounts: Object.fromEntries(statusCounts.map((s) => [s.status, s.n])),
		daily: daily.map((d) => ({
			date: d.process_date,
			bales: d.bales,
			qty: num(d.qty),
			sales: num(d.sales)
		})),
		byCategory: byCategory.map((c) => ({
			itemCode: c.item_code,
			bales: c.bales,
			avgGp: num(c.avg_gp),
			sales: num(c.sales),
			cost: seeCost ? num(c.cost) : void 0
		})),
		byBranch: byBranch.map((b) => ({
			branch: b.branch,
			bales: b.bales,
			avgGp: num(b.avg_gp),
			sales: num(b.sales)
		})),
		holds: holds.map((h) => ({
			id: h.id,
			baleNumber: h.bale_number,
			itemCode: h.item_code,
			status: h.status,
			gpPct: num(h.gp_pct)
		})),
		qualityExceptions: quality[0]?.n ?? 0,
		weekly
	};
});
var listSuppliers_createServerFn_handler = createServerRpc({
	id: "05aa39ac943c18a7577eaf1419157b2f511882ee0b4bb1ca9124f5178ff390b6",
	name: "listSuppliers",
	filename: "src/lib/taop/server.ts"
}, (opts) => listSuppliers.__executeServer(opts));
var listSuppliers = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listSuppliers_createServerFn_handler, async ({ context }) => {
	await requireProfile(context.userId);
	return (await getSql())`
      select id, name, code, notes, active from suppliers where active = true order by name
    `;
});
var createSupplier_createServerFn_handler = createServerRpc({
	id: "ffa44e00618969e91bfac8747cb1d79236ea97e3c6a921516f9e597d27c1e105",
	name: "createSupplier",
	filename: "src/lib/taop/server.ts"
}, (opts) => createSupplier.__executeServer(opts));
var createSupplier = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSupplier_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canManageInvoices(me.role)) throw new Error("Only accounts, managers or administrators can add suppliers.");
	const name = data.name.trim();
	const code = data.code.trim().toUpperCase();
	if (!name) throw new Error("Supplier name is required.");
	if (!code) throw new Error("Supplier short code is required.");
	const sql = await getSql();
	const existing = await sql`
      select id, active from suppliers where upper(code) = ${code} limit 1
    `;
	if (existing[0]) {
		if (existing[0].active) throw new Error(`Supplier code ${code} is already in use.`);
		await sql`
        update suppliers set active = true, name = ${name}, notes = ${data.notes?.trim() || null}
        where id = ${existing[0].id}
      `;
		await writeAudit("supplier", String(existing[0].id), "reactivated", me, {
			name,
			code
		});
		return { id: existing[0].id };
	}
	const rows = await sql`
      insert into suppliers (name, code, notes)
      values (${name}, ${code}, ${data.notes?.trim() || null})
      returning id
    `;
	await writeAudit("supplier", String(rows[0].id), "created", me, {
		name,
		code
	});
	return { id: rows[0].id };
});
var listInvoices_createServerFn_handler = createServerRpc({
	id: "c882f7492958b702dd9a0f6f902ea5697545ae803359faf3542bc5be4706dc72",
	name: "listInvoices",
	filename: "src/lib/taop/server.ts"
}, (opts) => listInvoices.__executeServer(opts));
var listInvoices = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listInvoices_createServerFn_handler, async ({ context }) => {
	const me = await requireProfile(context.userId);
	const rows = await (await getSql())`
      select i.id, i.invoice_number, i.invoice_date::text, i.shipment_ref, i.container_ref,
        i.evidence_note, s.name as supplier_name, s.code as supplier_code,
        (select count(*)::int from invoice_lines l where l.invoice_id = i.id) as line_count
      from invoices i
      join suppliers s on s.id = i.supplier_id
      order by i.invoice_date desc, i.id desc
    `;
	return {
		canSeeCost: canSeeCost(me.role),
		canManage: canManageInvoices(me.role),
		invoices: rows
	};
});
var getInvoice_createServerFn_handler = createServerRpc({
	id: "acd7ef3669ce1005258a3665556f10887793fd9c62c6b7079d1870273327c4de",
	name: "getInvoice",
	filename: "src/lib/taop/server.ts"
}, (opts) => getInvoice.__executeServer(opts));
var getInvoice = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(getInvoice_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	const sql = await getSql();
	const inv = await sql`
      select i.id, i.invoice_number, i.invoice_date::text, i.shipment_ref, i.container_ref,
        i.evidence_note, i.supplier_id, s.name as supplier_name, s.code as supplier_code
      from invoices i join suppliers s on s.id = i.supplier_id
      where i.id = ${data.id}
    `;
	if (!inv[0]) throw new Error("Invoice not found");
	const lines = await sql`
      select id, item_code, bale_weight_kg::text, normal_price::text, discounted_price::text,
        gst_status, freight_adjustment::text, landed_cost_adjustment::text,
        effective_date::text, unit_cost::text, notes
      from invoice_lines where invoice_id = ${data.id} order by item_code
    `;
	const see = canSeeCost(me.role);
	return {
		canSeeCost: see,
		canManage: canManageInvoices(me.role),
		invoice: inv[0],
		lines: lines.map((l) => ({
			id: l.id,
			itemCode: l.item_code,
			baleWeightKg: l.bale_weight_kg == null ? null : num(l.bale_weight_kg),
			gstStatus: l.gst_status,
			effectiveDate: l.effective_date,
			notes: l.notes,
			...see ? {
				normalPrice: num(l.normal_price),
				discountedPrice: num(l.discounted_price),
				freightAdjustment: num(l.freight_adjustment),
				landedCostAdjustment: num(l.landed_cost_adjustment),
				unitCost: num(l.unit_cost)
			} : {}
		}))
	};
});
var createInvoice_createServerFn_handler = createServerRpc({
	id: "ac6e3d597c1e505c4ef1059c77ea2e93b1611b3d8ebbd4c1174ae26dd28eae05",
	name: "createInvoice",
	filename: "src/lib/taop/server.ts"
}, (opts) => createInvoice.__executeServer(opts));
var createInvoice = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createInvoice_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canManageInvoices(me.role)) throw new Error("Not authorized to maintain invoices");
	if (!data.lines?.length) throw new Error("Invoice requires at least one line");
	const sql = await getSql();
	const invoiceId = (await sql`
      insert into invoices (
        supplier_id, invoice_number, invoice_date, shipment_ref, container_ref,
        evidence_note, created_by, centre_id, invoice_total, supplier_ref,
        is_import, wharfage, cartage, storage, customs_duty, other_charges, charges_note
      ) values (
        ${data.supplierId}, ${data.invoiceNumber.trim()}, ${data.invoiceDate},
        ${data.shipmentRef?.trim() || null}, ${data.containerRef?.trim() || null},
        ${data.evidenceNote?.trim() || null}, ${me.userId},
        ${data.centreId ?? null}, ${data.invoiceTotal ?? null},
        ${data.supplierRef?.trim() || null},
        ${!!data.isImport}, ${num(data.wharfage)}, ${num(data.cartage)},
        ${num(data.storage)}, ${num(data.customsDuty)}, ${num(data.otherCharges)},
        ${data.chargesNote?.trim() || null}
      ) returning id
    `)[0].id;
	const lineWeight = (l) => num(l.quantitySupplied) * num(l.baleWeightKg);
	const byWeightPool = data.isImport ? num(data.wharfage) + num(data.cartage) + num(data.storage) + num(data.otherCharges) : 0;
	const byValuePool = data.isImport ? num(data.customsDuty) : 0;
	const totalWeight = data.lines.reduce((a, l) => a + lineWeight(l), 0);
	const totalValue = data.lines.reduce((a, l) => a + num(l.lineTotal), 0);
	for (const line of data.lines) {
		const w = lineWeight(line);
		const weightShare = totalWeight > 0 ? w / totalWeight : 0;
		const valueShare = totalValue > 0 ? num(line.lineTotal) / totalValue : 0;
		const lineImportCost = byWeightPool * weightShare + byValuePool * valueShare;
		const importCostPerKg = w > 0 ? Math.round(lineImportCost / w * 1e4) / 1e4 : 0;
		const unitCost = Math.round((unitCostFromLine({
			discountedPrice: line.discountedPrice,
			freightAdjustment: line.freightAdjustment,
			landedCostAdjustment: line.landedCostAdjustment
		}) + importCostPerKg) * 1e4) / 1e4;
		await sql`
        insert into invoice_lines (
          invoice_id, item_code, bale_weight_kg, normal_price, discounted_price,
          gst_status, freight_adjustment, landed_cost_adjustment, effective_date,
          unit_cost, notes, quantity_ordered, quantity_supplied, line_total,
          description, import_cost_per_kg
        ) values (
          ${invoiceId}, ${line.itemCode.trim().toUpperCase()},
          ${line.baleWeightKg ?? null}, ${line.normalPrice}, ${line.discountedPrice},
          ${line.gstStatus}, ${line.freightAdjustment}, ${line.landedCostAdjustment},
          ${line.effectiveDate}, ${unitCost}, ${line.notes ?? null},
          ${line.quantityOrdered ?? null}, ${line.quantitySupplied ?? null},
          ${line.lineTotal ?? null},
          ${line.description?.trim() || null}, ${importCostPerKg}
        )
      `;
	}
	await writeAudit("invoice", String(invoiceId), "created", me, {
		invoiceNumber: data.invoiceNumber,
		lines: data.lines.length
	});
	return { id: invoiceId };
});
var listInvoiceLinesForItem_createServerFn_handler = createServerRpc({
	id: "4f2f1c1aee3c3338f5f6641b8f99debcb8515fdf08e6ad8d670572ce9d5887ed",
	name: "listInvoiceLinesForItem",
	filename: "src/lib/taop/server.ts"
}, (opts) => listInvoiceLinesForItem.__executeServer(opts));
var listInvoiceLinesForItem = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(listInvoiceLinesForItem_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	const rows = await (await getSql())`
      select l.id, l.item_code, l.unit_cost::text, l.effective_date::text,
        i.invoice_number, i.shipment_ref, s.code as supplier_code, l.bale_weight_kg::text
      from invoice_lines l
      join invoices i on i.id = l.invoice_id
      join suppliers s on s.id = i.supplier_id
      where upper(l.item_code) = ${data.itemCode.trim().toUpperCase()}
      order by l.effective_date desc, l.id desc
    `;
	const see = canSeeCost(me.role);
	return rows.map((r) => ({
		id: r.id,
		itemCode: r.item_code,
		effectiveDate: r.effective_date,
		invoiceNumber: r.invoice_number,
		shipmentRef: r.shipment_ref,
		supplierCode: r.supplier_code,
		baleWeightKg: r.bale_weight_kg == null ? null : num(r.bale_weight_kg),
		unitCost: see ? num(r.unit_cost) : void 0,
		label: see ? `${r.invoice_number} · ${r.shipment_ref ?? "no ship"} · unit K${num(r.unit_cost).toFixed(2)} · eff ${r.effective_date}` : `${r.invoice_number} · ${r.shipment_ref ?? "no ship"} · eff ${r.effective_date}`
	}));
});
var listBales_createServerFn_handler = createServerRpc({
	id: "51484c6b7984e6f53960ad70c684d33d3108e165a542e067ce781ca5c0206d55",
	name: "listBales",
	filename: "src/lib/taop/server.ts"
}, (opts) => listBales.__executeServer(opts));
var listBales = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d ?? {}).handler(listBales_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	const sql = await getSql();
	const status = data.status?.trim();
	const rows = status ? await sql`
          select b.id, b.bale_number, b.branch, b.process_date::text, b.item_code, b.weight_kg::text,
            b.status, b.release_type, b.is_quality_exception, b.current_version, b.pricer_name,
            v.total_qty::text, v.total_sales::text, v.cost_total::text, v.gp_amount::text, v.gp_pct::text,
            v.decision, v.suggested_decision, i.invoice_number, i.shipment_ref,
            l.description
          from bales b
          join bale_versions v on v.bale_id = b.id and v.version = b.current_version
          join invoice_lines l on l.id = b.invoice_line_id
          join invoices i on i.id = l.invoice_id
          where b.status = ${status}
          order by b.process_date desc, b.id desc
        ` : await sql`
          select b.id, b.bale_number, b.branch, b.process_date::text, b.item_code, b.weight_kg::text,
            b.status, b.release_type, b.is_quality_exception, b.current_version, b.pricer_name,
            v.total_qty::text, v.total_sales::text, v.cost_total::text, v.gp_amount::text, v.gp_pct::text,
            v.decision, v.suggested_decision, i.invoice_number, i.shipment_ref,
            l.description
          from bales b
          join bale_versions v on v.bale_id = b.id and v.version = b.current_version
          join invoice_lines l on l.id = b.invoice_line_id
          join invoices i on i.id = l.invoice_id
          order by b.process_date desc, b.id desc
        `;
	return (canSeeAllBranches(me.role) || !me.branch ? rows : rows.filter((r) => r.branch === me.branch)).map((r) => {
		const base = {
			id: r.id,
			baleNumber: r.bale_number,
			branch: r.branch,
			processDate: r.process_date,
			itemCode: r.item_code,
			description: r.description ?? null,
			weightKg: num(r.weight_kg),
			status: r.status,
			releaseType: r.release_type,
			isQualityException: r.is_quality_exception,
			currentVersion: r.current_version,
			pricerName: r.pricer_name,
			totalQty: num(r.total_qty),
			totalSales: num(r.total_sales),
			gpPct: num(r.gp_pct),
			decision: r.decision,
			suggestedDecision: r.suggested_decision,
			invoiceNumber: r.invoice_number,
			shipmentRef: r.shipment_ref
		};
		if (canSeeCost(me.role)) return {
			...base,
			costTotal: num(r.cost_total),
			gpAmount: num(r.gp_amount)
		};
		return base;
	});
});
var getBale_createServerFn_handler = createServerRpc({
	id: "e747db68ee2bc80b4029b5e4db0cc2bcf2f404802758c145c0601b05c0e91149",
	name: "getBale",
	filename: "src/lib/taop/server.ts"
}, (opts) => getBale.__executeServer(opts));
var getBale = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(getBale_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	const sql = await getSql();
	const bales = await sql`
      select b.*, i.invoice_number, i.shipment_ref, i.container_ref, i.invoice_date::text,
        s.name as supplier_name, s.code as supplier_code,
        l.unit_cost::text, l.item_code as line_item_code, l.description as item_description,
        l.effective_date::text as cost_effective_date,
        l.normal_price::text, l.discounted_price::text, l.freight_adjustment::text, l.landed_cost_adjustment::text
      from bales b
      join invoice_lines l on l.id = b.invoice_line_id
      join invoices i on i.id = l.invoice_id
      join suppliers s on s.id = i.supplier_id
      where b.id = ${data.id}
    `;
	if (!bales[0]) throw new Error("Bale not found");
	const b = bales[0];
	const versions = await sql`
      select * from bale_versions where bale_id = ${data.id} order by version asc
    `;
	const releases = await sql`
      select * from releases where bale_id = ${data.id} order by released_at desc
    `;
	const see = canSeeCost(me.role);
	const current = versions.find((v) => v.version === b.current_version) ?? versions[versions.length - 1];
	const whatsapp = current ? buildWhatsAppMessage({
		baleNumber: b.bale_number,
		itemCode: b.item_code,
		description: b.item_description ?? null,
		branch: b.branch,
		processDate: b.process_date,
		decision: current.decision || current.suggested_decision,
		totalSales: num(current.total_sales),
		gpPct: num(current.gp_pct),
		aQty: num(current.a_qty),
		aReducedQty: num(current.a_reduced_qty),
		issue: current.decision_reason || current.notes || null,
		action: null
	}) : "";
	const mapVersion = (v) => {
		const base = {
			id: v.id,
			version: v.version,
			aQty: num(v.a_qty),
			aValue: num(v.a_value),
			aReducedQty: num(v.a_reduced_qty),
			aReducedValue: num(v.a_reduced_value),
			bQty: num(v.b_qty),
			bValue: num(v.b_value),
			cQty: num(v.c_qty),
			cValue: num(v.c_value),
			totalQty: num(v.total_qty),
			totalSales: num(v.total_sales),
			gpPct: num(v.gp_pct),
			aPct: num(v.a_pct),
			bPct: num(v.b_pct),
			cPct: num(v.c_pct),
			suggestedDecision: v.suggested_decision,
			decision: v.decision,
			decisionReason: v.decision_reason,
			overrideReason: v.override_reason,
			isQualityException: v.is_quality_exception,
			submittedBy: v.submitted_by,
			submittedAt: v.submitted_at,
			approvedBy: v.approved_by,
			approvedAt: v.approved_at,
			isLatestApproved: v.is_latest_approved,
			notes: v.notes
		};
		if (see) return {
			...base,
			costTotal: num(v.cost_total),
			gpAmount: num(v.gp_amount)
		};
		return base;
	};
	return {
		profile: me,
		canSeeCost: see,
		canRecheck: canRecheck(me.role),
		canApprove: canApprove(me.role),
		canProcess: canProcessBales(me.role),
		bale: {
			id: b.id,
			baleNumber: b.bale_number,
			branch: b.branch,
			processDate: String(b.process_date),
			itemCode: b.item_code,
			description: b.item_description ?? null,
			weightKg: num(b.weight_kg),
			status: b.status,
			releaseType: b.release_type,
			isQualityException: b.is_quality_exception,
			currentVersion: b.current_version,
			pricerName: b.pricer_name,
			qualityNotes: b.quality_notes,
			photoNote: b.photo_note,
			invoiceNumber: b.invoice_number,
			shipmentRef: b.shipment_ref,
			containerRef: b.container_ref,
			supplierName: b.supplier_name,
			supplierCode: b.supplier_code,
			costEffectiveDate: b.cost_effective_date,
			unitCost: see ? num(b.unit_cost) : void 0
		},
		versions: versions.map(mapVersion),
		releases: releases.map((r) => ({
			id: r.id,
			releasedAt: r.released_at,
			approvedBy: r.approved_by,
			releaseType: r.release_type,
			quantity: num(r.quantity),
			salesValue: num(r.sales_value),
			railAllocation: r.rail_allocation,
			storeAllocation: r.store_allocation
		})),
		whatsapp
	};
});
var createBale_createServerFn_handler = createServerRpc({
	id: "a8f0526a04b5602a66159e02461221125b4b30cdd066763e958b75b8c8b1b136",
	name: "createBale",
	filename: "src/lib/taop/server.ts"
}, (opts) => createBale.__executeServer(opts));
var createBale = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createBale_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canProcessBales(me.role)) throw new Error("Not authorized to process bales");
	if (!data.invoiceLineId) throw new Error("Every bale must link to a specific invoice cost line.");
	if (!data.baleNumber?.trim()) throw new Error("Bale number is required");
	validateAReducedSplit(data);
	const sql = await getSql();
	if ((await sql`
      select id from bales
      where branch = ${data.branch}
        and process_date = ${data.processDate}::date
        and bale_number = ${data.baleNumber.trim()}
      limit 1
    `)[0]) throw new Error(`Bale ${data.baleNumber.trim()} already exists at ${data.branch} on ${data.processDate}. Use the next number in today's sequence for this shop.`);
	const lines = await sql`
      select id, item_code, unit_cost::text, invoice_id from invoice_lines where id = ${data.invoiceLineId}
    `;
	if (!lines[0]) throw new Error("Invoice cost line not found — escalate unknown costs.");
	const line = lines[0];
	if (line.item_code.toUpperCase() !== data.itemCode.trim().toUpperCase()) throw new Error("Invoice line item code does not match bale item code.");
	const stockUnit = (await sql`
        select u.id, u.unit_number, u.freight_per_kg::text
        from stock_units u
        join branches b on b.id = u.branch_id
        where u.status = 'at_shop'
          and u.invoice_line_id = ${line.id}
          and b.name = ${data.branch}
        order by u.received_at asc, u.id asc
        limit 1
      `)[0];
	const freightPerKg = stockUnit ? num(stockUnit.freight_per_kg) : 0;
	const unitCost = Math.round((num(line.unit_cost) + freightPerKg) * 1e4) / 1e4;
	const gp = calculateGp({
		aQty: data.aQty,
		aValue: data.aValue,
		bQty: data.bQty,
		bValue: data.bValue,
		cQty: data.cQty,
		cValue: data.cValue
	}, unitCost, data.weightKg);
	const inv = await sql`
      select shipment_ref from invoices where id = ${line.invoice_id}
    `;
	const policy = selectPolicy(await loadPolicies(), {
		shipmentRef: inv[0]?.shipment_ref,
		itemCode: data.itemCode
	});
	const quality = !!data.isQualityException;
	const suggested = suggestDecision(gp.gpPct, policy, quality);
	let status = "submitted";
	let decision = suggested.decision;
	if (isHoldDecision(decision) || isRejectDecision(decision) || quality) status = isRejectDecision(decision) ? "rejected" : "hold";
	else if (isReleaseDecision(decision)) status = "hold";
	const bid = (await sql`
      insert into bales (
        bale_number, branch, process_date, item_code, weight_kg, invoice_line_id,
        quality_notes, pricer_name, photo_note, status, is_quality_exception,
        current_version, created_by, stock_unit_id, freight_per_kg
      ) values (
        ${data.baleNumber.trim()}, ${data.branch}, ${data.processDate},
        ${data.itemCode.trim().toUpperCase()}, ${data.weightKg}, ${data.invoiceLineId},
        ${data.qualityNotes?.trim() || null}, ${data.pricerName.trim()},
        ${data.photoNote?.trim() || null}, ${status}, ${quality},
        1, ${me.userId}, ${stockUnit?.id ?? null}, ${freightPerKg}
      ) returning id
    `)[0].id;
	if (stockUnit) await sql`update stock_units set status = 'consumed' where id = ${stockUnit.id}`;
	await sql`
      insert into bale_versions (
        bale_id, version, a_qty, a_value, a_reduced_qty, a_reduced_value,
        b_qty, b_value, c_qty, c_value,
        total_qty, total_sales, cost_total, gp_amount, gp_pct, a_pct, b_pct, c_pct,
        suggested_decision, decision, decision_reason, is_quality_exception,
        submitted_by, is_latest_approved, notes
      ) values (
        ${bid}, 1,
        ${data.aQty}, ${data.aValue}, ${data.aReducedQty ?? 0}, ${data.aReducedValue ?? 0},
        ${data.bQty}, ${data.bValue}, ${data.cQty}, ${data.cValue},
        ${gp.totalQty}, ${gp.totalSales}, ${gp.costTotal}, ${gp.gpAmount}, ${gp.gpPct},
        ${gp.aPct}, ${gp.bPct}, ${gp.cPct},
        ${suggested.decision}, ${decision}, ${suggested.message}, ${quality},
        ${me.displayName}, false, ${suggested.message}
      )
    `;
	await writeAudit("bale", String(bid), "submitted", me, {
		baleNumber: data.baleNumber,
		gpPct: gp.gpPct,
		decision,
		invoiceLineId: data.invoiceLineId,
		version: 1,
		stockUnit: stockUnit?.unit_number ?? null,
		freightPerKg
	});
	return {
		id: bid,
		status,
		decision,
		gpPct: gp.gpPct
	};
});
var submitRecheck_createServerFn_handler = createServerRpc({
	id: "0e55ce48a95ab2344dff1789a336f85910045e7ef71abe347c3948482449d417",
	name: "submitRecheck",
	filename: "src/lib/taop/server.ts"
}, (opts) => submitRecheck.__executeServer(opts));
var submitRecheck = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(submitRecheck_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canRecheck(me.role)) throw new Error("Only supervisors/managers can submit rechecks");
	validateAReducedSplit(data);
	const sql = await getSql();
	const bales = await sql`select * from bales where id = ${data.baleId}`;
	if (!bales[0]) throw new Error("Bale not found");
	const bale = bales[0];
	const lines = await sql`
      select unit_cost::text, invoice_id from invoice_lines where id = ${bale.invoice_line_id}
    `;
	if (!lines[0]) throw new Error("Linked invoice cost missing — escalate.");
	const unitCost = num(lines[0].unit_cost);
	const gp = calculateGp({
		aQty: data.aQty,
		aValue: data.aValue,
		bQty: data.bQty,
		bValue: data.bValue,
		cQty: data.cQty,
		cValue: data.cValue
	}, unitCost, num(bale.weight_kg));
	const inv = await sql`
      select shipment_ref from invoices where id = ${lines[0].invoice_id}
    `;
	const quality = data.isQualityException ?? false;
	const suggested = suggestDecision(gp.gpPct, selectPolicy(await loadPolicies(), {
		shipmentRef: inv[0]?.shipment_ref,
		itemCode: bale.item_code
	}), quality);
	const nextVersion = bale.current_version + 1;
	await sql`
      insert into bale_versions (
        bale_id, version, a_qty, a_value, a_reduced_qty, a_reduced_value,
        b_qty, b_value, c_qty, c_value,
        total_qty, total_sales, cost_total, gp_amount, gp_pct, a_pct, b_pct, c_pct,
        suggested_decision, decision, decision_reason, is_quality_exception,
        submitted_by, reviewed_by, reviewed_at, is_latest_approved, notes
      ) values (
        ${data.baleId}, ${nextVersion},
        ${data.aQty}, ${data.aValue}, ${data.aReducedQty ?? 0}, ${data.aReducedValue ?? 0},
        ${data.bQty}, ${data.bValue}, ${data.cQty}, ${data.cValue},
        ${gp.totalQty}, ${gp.totalSales}, ${gp.costTotal}, ${gp.gpAmount}, ${gp.gpPct},
        ${gp.aPct}, ${gp.bPct}, ${gp.cPct},
        ${suggested.decision}, ${suggested.decision}, ${suggested.message}, ${quality},
        ${me.displayName}, ${me.displayName}, now(), false, ${data.notes ?? suggested.message}
      )
    `;
	await sql`
      update bales set
        current_version = ${nextVersion},
        status = ${isRejectDecision(suggested.decision) ? "rejected" : isReleaseDecision(suggested.decision) ? "hold" : "hold"},
        is_quality_exception = ${quality}
      where id = ${data.baleId}
    `;
	await writeAudit("bale", String(data.baleId), "recheck_submitted", me, {
		version: nextVersion,
		gpPct: gp.gpPct,
		decision: suggested.decision,
		note: "Original submission retained in audit/version history"
	});
	return {
		version: nextVersion,
		gpPct: gp.gpPct,
		decision: suggested.decision
	};
});
var approveBale_createServerFn_handler = createServerRpc({
	id: "3ac8cd802555b1b4b39299ddc077a8160031ac77fbe72b2884937ae3d73d50d9",
	name: "approveBale",
	filename: "src/lib/taop/server.ts"
}, (opts) => approveBale.__executeServer(opts));
var approveBale = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(approveBale_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canApprove(me.role)) throw new Error("Only managers can approve release");
	if (!DECISIONS.includes(data.decision)) throw new Error("Invalid decision");
	const sql = await getSql();
	const bales = await sql`select id, current_version, bale_number, status from bales where id = ${data.baleId}`;
	if (!bales[0]) throw new Error("Bale not found");
	const vers = await sql`
      select * from bale_versions
      where bale_id = ${data.baleId} and version = ${bales[0].current_version}
    `;
	if (!vers[0]) throw new Error("Current version missing");
	const v = vers[0];
	const suggested = v.suggested_decision;
	const isOverride = data.decision !== suggested;
	if (isOverride && !data.overrideReason?.trim()) throw new Error("A reason is required for every management override.");
	if (isReleaseDecision(data.decision) && !data.releaseType) throw new Error("Release type is required for approved releases.");
	await sql`
      update bale_versions set is_latest_approved = false where bale_id = ${data.baleId}
    `;
	let status = "hold";
	if (isReleaseDecision(data.decision)) status = "approved";
	else if (isRejectDecision(data.decision)) status = "rejected";
	else status = "hold";
	await sql`
      update bale_versions set
        decision = ${data.decision},
        decision_reason = ${data.notes ?? null},
        override_reason = ${isOverride ? data.overrideReason.trim() : null},
        approved_by = ${me.displayName},
        approved_at = now(),
        is_latest_approved = ${isReleaseDecision(data.decision)}
      where id = ${v.id}
    `;
	await sql`
      update bales set
        status = ${status},
        release_type = ${isReleaseDecision(data.decision) ? data.releaseType : null}
      where id = ${data.baleId}
    `;
	await writeAudit("bale", String(data.baleId), "management_decision", me, {
		decision: data.decision,
		override: isOverride,
		overrideReason: data.overrideReason ?? null,
		version: bales[0].current_version
	});
	return {
		status,
		decision: data.decision
	};
});
var releaseBale_createServerFn_handler = createServerRpc({
	id: "e4de3afd96de30ec583e7179102165fa6f9f482f5739cdfc800b051673d39574",
	name: "releaseBale",
	filename: "src/lib/taop/server.ts"
}, (opts) => releaseBale.__executeServer(opts));
var releaseBale = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(releaseBale_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canApprove(me.role)) throw new Error("Only managers can record rail release");
	const sql = await getSql();
	const bales = await sql`select id, status, release_type, current_version from bales where id = ${data.baleId}`;
	if (!bales[0]) throw new Error("Bale not found");
	if (bales[0].status !== "approved") throw new Error("Bale is not available for release until management approval is recorded.");
	const vers = await sql`
      select id, total_qty::text, total_sales::text, decision from bale_versions
      where bale_id = ${data.baleId} and version = ${bales[0].current_version}
    `;
	if (!vers[0] || !isReleaseDecision(vers[0].decision)) throw new Error("Latest approved version is not a release decision.");
	await sql`
      insert into releases (
        bale_id, version_id, approved_by, release_type, quantity, sales_value,
        rail_allocation, store_allocation, notes
      ) values (
        ${data.baleId}, ${vers[0].id}, ${me.displayName},
        ${bales[0].release_type ?? "normal"},
        ${num(vers[0].total_qty)}, ${num(vers[0].total_sales)},
        ${data.railAllocation?.trim() || null},
        ${data.storeAllocation?.trim() || null},
        ${data.notes?.trim() || null}
      )
    `;
	await sql`update bales set status = 'released' where id = ${data.baleId}`;
	await writeAudit("bale", String(data.baleId), "released_to_rail", me, {
		rail: data.railAllocation,
		store: data.storeAllocation
	});
	try {
		const info = await sql`
        select b.branch, current_date::text as d from bales b where b.id = ${data.baleId}
      `;
		if (info[0]) {
			const { exportStructuredRelease } = await import("./structured-export-DD8QyeHT.mjs");
			await exportStructuredRelease(info[0].branch, info[0].d);
		}
	} catch (err) {
		console.error("[structured-export] failed (release itself succeeded):", err);
	}
	return { ok: true };
});
var listPolicies_createServerFn_handler = createServerRpc({
	id: "3c1cd37e7fdd57c2af1d609e35c928d80dc2a6c3160fd9d04579d9fa9bd1e6b4",
	name: "listPolicies",
	filename: "src/lib/taop/server.ts"
}, (opts) => listPolicies.__executeServer(opts));
var listPolicies = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listPolicies_createServerFn_handler, async ({ context }) => {
	const me = await requireProfile(context.userId);
	return {
		canManage: canManageRules(me.role),
		policies: await loadPolicies()
	};
});
var upsertPolicy_createServerFn_handler = createServerRpc({
	id: "726d749f11bed01d14f11094587100ca5af92749f5740a920a7f776d4e9cd5ee",
	name: "upsertPolicy",
	filename: "src/lib/taop/server.ts"
}, (opts) => upsertPolicy.__executeServer(opts));
var upsertPolicy = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(upsertPolicy_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	if (!canManageRules(me.role)) throw new Error("Not authorized to manage GP policies");
	const sql = await getSql();
	if (data.id) {
		await sql`
        update gp_policies set
          name = ${data.name},
          shipment_ref = ${data.shipmentRef?.trim() || null},
          item_code = ${data.itemCode?.trim() || null},
          strong_min = ${data.strongMin},
          approved_min = ${data.approvedMin},
          review_min = ${data.reviewMin},
          special_min = ${data.specialMin ?? null},
          active = ${data.active},
          notes = ${data.notes ?? null}
        where id = ${data.id}
      `;
		await writeAudit("policy", String(data.id), "updated", me, data);
		return { id: data.id };
	}
	const rows = await sql`
      insert into gp_policies (
        name, shipment_ref, item_code, strong_min, approved_min, review_min, special_min, active, notes
      ) values (
        ${data.name}, ${data.shipmentRef?.trim() || null}, ${data.itemCode?.trim() || null},
        ${data.strongMin}, ${data.approvedMin}, ${data.reviewMin}, ${data.specialMin ?? null},
        ${data.active}, ${data.notes ?? null}
      ) returning id
    `;
	await writeAudit("policy", String(rows[0].id), "created", me, data);
	return { id: rows[0].id };
});
var listAudit_createServerFn_handler = createServerRpc({
	id: "859536467a2b55a214a8afe669e37a5eb5b17e7f75a06c709dce2324c4ffd132",
	name: "listAudit",
	filename: "src/lib/taop/server.ts"
}, (opts) => listAudit.__executeServer(opts));
var listAudit = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(listAudit_createServerFn_handler, async ({ context }) => {
	const me = await requireProfile(context.userId);
	if (!canSeeCost(me.role) && me.role !== "supervisor") {
		if (me.role === "pricing_clerk") throw new Error("Audit log requires elevated access");
	}
	return (await (await getSql())`
      select id, entity_type, entity_id, action, actor_name, details, created_at::text
      from audit_log order by id desc limit 200
    `).map((r) => ({
		id: r.id,
		entityType: r.entity_type,
		entityId: r.entity_id,
		action: r.action,
		actorName: r.actor_name,
		details: r.details,
		createdAt: r.created_at
	}));
});
var previewGp_createServerFn_handler = createServerRpc({
	id: "92bf1b37458eb5e439886b908f6466eba98e057638cdc53364901b38457873fd",
	name: "previewGp",
	filename: "src/lib/taop/server.ts"
}, (opts) => previewGp.__executeServer(opts));
var previewGp = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(previewGp_createServerFn_handler, async ({ context, data }) => {
	const me = await requireProfile(context.userId);
	const sql = await getSql();
	const lines = await sql`
      select unit_cost::text, invoice_id, item_code from invoice_lines where id = ${data.invoiceLineId}
    `;
	if (!lines[0]) throw new Error("Select a valid invoice cost line — never assume cost.");
	const unitCost = num(lines[0].unit_cost);
	const gp = calculateGp({
		aQty: data.aQty,
		aValue: data.aValue,
		bQty: data.bQty,
		bValue: data.bValue,
		cQty: data.cQty,
		cValue: data.cValue
	}, unitCost, data.weightKg);
	const inv = await sql`
      select shipment_ref from invoices where id = ${lines[0].invoice_id}
    `;
	const suggested = suggestDecision(gp.gpPct, selectPolicy(await loadPolicies(), {
		shipmentRef: inv[0]?.shipment_ref,
		itemCode: data.itemCode
	}), !!data.isQualityException);
	return {
		...gp,
		unitCost: canSeeCost(me.role) ? unitCost : void 0,
		costTotal: canSeeCost(me.role) ? gp.costTotal : void 0,
		gpAmount: canSeeCost(me.role) ? gp.gpAmount : void 0,
		suggestedDecision: suggested.decision,
		band: suggested.band,
		message: suggested.message
	};
});
//#endregion
export { approveBale_createServerFn_handler, bootstrapTaop_createServerFn_handler, createBale_createServerFn_handler, createInvoice_createServerFn_handler, createSupplier_createServerFn_handler, getBale_createServerFn_handler, getDashboard_createServerFn_handler, getInvoice_createServerFn_handler, getMyProfile_createServerFn_handler, listAudit_createServerFn_handler, listBales_createServerFn_handler, listInvoiceLinesForItem_createServerFn_handler, listInvoices_createServerFn_handler, listPolicies_createServerFn_handler, listPricers_createServerFn_handler, listProfiles_createServerFn_handler, listSuppliers_createServerFn_handler, previewGp_createServerFn_handler, releaseBale_createServerFn_handler, submitRecheck_createServerFn_handler, updateProfileBranch_createServerFn_handler, updateProfileRole_createServerFn_handler, upsertPolicy_createServerFn_handler };
