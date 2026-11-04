import { createServerFn } from "@tanstack/react-start";
import { getSql } from "@/lib/db";
import { authMiddleware } from "@/lib/auth/middleware";
import { validateFiveGrades } from "./five-grade-validation";
import {
  buildWhatsAppMessage,
  calculateGp,
  selectPolicy,
  suggestDecision,
  unitCostFromLine,
  type GpPolicy,
} from "./gp";
import {
  canApprove,
  canSeeAllBranches,
  canManageInvoices,
  canManageRules,
  canManageUsers,
  canProcessBales,
  canRecheck,
  canSeeCost,
  DECISIONS,
  isHoldDecision,
  isRejectDecision,
  isReleaseDecision,
  type Decision,
  type ReleaseType,
  type Role,
  type AppProfile,
} from "./types";

type ProfileRow = {
  user_id: string;
  email: string;
  display_name: string;
  role: Role;
  branch: string | null;
  active: boolean;
};

function mapProfile(r: ProfileRow): AppProfile {
  return {
    userId: r.user_id,
    email: r.email,
    displayName: r.display_name,
    role: r.role,
    branch: r.branch ?? null,
    active: r.active,
  };
}

async function requireProfile(userId: string): Promise<AppProfile> {
  const sql = await getSql();
  const rows = await sql<ProfileRow>`
    select user_id, email, display_name, role, branch, active
    from app_profiles where user_id = ${userId} limit 1
  `;
  if (!rows[0] || !rows[0].active) {
    throw new Error("No active TAOP profile for this user. Contact an administrator.");
  }
  return mapProfile(rows[0]);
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
      ${entityType},
      ${entityId},
      ${action},
      ${actor?.userId ?? null},
      ${actor?.displayName ?? null},
      ${JSON.stringify(details ?? {})}
    )
  `;
}

function num(v: unknown): number {
  if (typeof v === "number") return v;
  if (typeof v === "string") return Number(v);
  return Number(v ?? 0);
}

function stripCostFromBale<T extends Record<string, unknown>>(row: T, role: Role): T {
  if (canSeeCost(role)) return row;
  const {
    unit_cost: _u,
    cost_total: _c,
    gp_amount: _g,
    normal_price: _n,
    discounted_price: _d,
    freight_adjustment: _f,
    landed_cost_adjustment: _l,
    ...rest
  } = row as T & Record<string, unknown>;
  return rest as T;
}

// ── Bootstrap / seed ────────────────────────────────────────────────────────

const DEMO_USERS: Array<{
  email: string;
  password: string;
  name: string;
  role: Role;
}> = [
  { email: "clerk@taop.local", password: "demo1234", name: "Pricing Clerk", role: "pricing_clerk" },
  { email: "supervisor@taop.local", password: "demo1234", name: "Floor Supervisor", role: "supervisor" },
  { email: "manager@taop.local", password: "demo1234", name: "Operations Manager", role: "manager" },
  { email: "accounts@taop.local", password: "demo1234", name: "Accounts Officer", role: "accounts" },
  { email: "procurement@taop.local", password: "demo1234", name: "Procurement Lead", role: "procurement" },
  { email: "admin@taop.local", password: "demo1234", name: "System Admin", role: "administrator" },
];

export const bootstrapTaop = createServerFn({ method: "POST" }).handler(async () => {
  const sql = await getSql();

  // One-time initialization only. Once seeded, this is a permanent no-op: it
  // must never recreate demo users, reset roles, or reactivate deactivated
  // accounts on a live installation (bootstrap is reachable pre-auth).
  const already = await sql<{ value: string }>`
    select value from seed_meta where key = 'demo_data' limit 1
  `;
  if (already[0]?.value === "1") {
    return { ok: true, seeded: false };
  }

  // Seed demo auth users via Better Auth API (real accounts)
  const { auth } = await import("@/lib/auth/server");
  for (const u of DEMO_USERS) {
    const existing = await sql<{ id: string }>`
      select id from "user" where email = ${u.email} limit 1
    `;
    let userId = existing[0]?.id;
    if (!userId) {
      try {
        const res = await auth.api.signUpEmail({
          body: {
            email: u.email,
            password: u.password,
            name: u.name,
          },
        });
        userId = res.user?.id;
      } catch {
        const again = await sql<{ id: string }>`
          select id from "user" where email = ${u.email} limit 1
        `;
        userId = again[0]?.id;
      }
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

  const seeded = await sql<{ value: string }>`
    select value from seed_meta where key = 'demo_data' limit 1
  `;
  if (seeded[0]?.value === "1") {
    return { ok: true, seeded: false };
  }

  // Suppliers
  const sup = await sql<{ id: number }>`
    insert into suppliers (name, code, notes)
    values
      ('Pacific Bulk Apparel', 'PBA', 'Primary mixed clothing supplier'),
      ('Ocean Trade Textiles', 'OTT', 'Premium graded stock'),
      ('Island Import Co', 'IIC', 'Secondary source — variable quality')
    returning id
  `;
  // PGLite returns only last? Actually multi-row insert returning should work.
  // Safer: insert one by one if needed
  let pbaId = sup[0]?.id;
  let ottId = sup[1]?.id;
  let iicId = sup[2]?.id;
  if (!ottId || !iicId) {
    const all = await sql<{ id: number; code: string }>`select id, code from suppliers`;
    pbaId = all.find((s) => s.code === "PBA")?.id ?? pbaId;
    ottId = all.find((s) => s.code === "OTT")?.id ?? ottId;
    iicId = all.find((s) => s.code === "IIC")?.id ?? iicId;
  }

  // Invoices with different costs for same item codes (price changes between invoices)
  const inv1 = await sql<{ id: number }>`
    insert into invoices (supplier_id, invoice_number, invoice_date, shipment_ref, container_ref, evidence_note, created_by)
    values (${pbaId!}, 'INV-2026-0412', '2026-07-12', 'SHP-M6-JUL', 'MSCU-88421', 'Scanned invoice on file', 'seed')
    returning id
  `;
  const inv2 = await sql<{ id: number }>`
    insert into invoices (supplier_id, invoice_number, invoice_date, shipment_ref, container_ref, evidence_note, created_by)
    values (${pbaId!}, 'INV-2026-0488', '2026-07-28', 'SHP-M6-AUG', 'MSCU-90112', 'Updated pricing schedule', 'seed')
    returning id
  `;
  const inv3 = await sql<{ id: number }>`
    insert into invoices (supplier_id, invoice_number, invoice_date, shipment_ref, container_ref, evidence_note, created_by)
    values (${ottId!}, 'OTT-7781', '2026-07-20', 'SHP-PREM-01', 'HLCU-55201', 'Premium lot', 'seed')
    returning id
  `;

  // M6PKP cost change between shipments — critical demo of invoice-linked cost
  await sql`
    insert into invoice_lines (
      invoice_id, item_code, bale_weight_kg, normal_price, discounted_price,
      gst_status, freight_adjustment, landed_cost_adjustment, effective_date, unit_cost, notes
    ) values
    (${inv1[0]!.id}, 'M6PKP', 45, 28.00, 24.50, 'inclusive', 1.20, 0.80, '2026-07-12', 26.50, 'July shipment rate'),
    (${inv1[0]!.id}, 'M8DEN', 50, 32.00, 29.00, 'inclusive', 1.00, 0.50, '2026-07-12', 30.50, null),
    (${inv2[0]!.id}, 'M6PKP', 45, 30.00, 27.00, 'inclusive', 1.40, 0.90, '2026-07-28', 29.30, 'August price increase'),
    (${inv2[0]!.id}, 'W4MIX', 40, 22.00, 19.50, 'exclusive', 1.10, 0.60, '2026-07-28', 21.20, null),
    (${inv3[0]!.id}, 'K2KID', 35, 26.00, 23.00, 'inclusive', 0.90, 0.40, '2026-07-20', 24.30, 'Kids premium')
  `;

  await sql`
    insert into gp_policies (name, shipment_ref, item_code, strong_min, approved_min, review_min, special_min, active, notes)
    values
      ('Standard release policy', null, null, 40, 30, 25, null, true, 'TopTown SOP: 40% GP target; below 40% can be acceptable at management discretion (e.g. Mix Clothing UCL New Quality)'),
      ('SHP-PREM-01 management control', 'SHP-PREM-01', null, 50, 50, 40, 50, true, 'Management imposed 50% GP minimum on premium shipment')
  `;

  // Sample bales with versions
  const lines = await sql<{ id: number; item_code: string; unit_cost: string; invoice_id: number }>`
    select id, item_code, unit_cost::text, invoice_id from invoice_lines order by id
  `;
  const m6jul = lines.find((l) => l.item_code === "M6PKP" && num(l.unit_cost) === 26.5)!;
  const m6aug = lines.find((l) => l.item_code === "M6PKP" && num(l.unit_cost) === 29.3)!;
  const m8 = lines.find((l) => l.item_code === "M8DEN")!;
  const k2 = lines.find((l) => l.item_code === "K2KID")!;

  async function seedBale(opts: {
    number: string;
    branch: string;
    date: string;
    item: string;
    weight: number;
    lineId: number;
    unitCost: number;
    grades: { aQty: number; aValue: number; bQty: number; bValue: number; cQty: number; cValue: number };
    pricer: string;
    quality?: boolean;
    status: string;
    decision?: Decision;
    releaseType?: ReleaseType;
    approve?: boolean;
  }) {
    const gp = calculateGp(opts.grades, opts.unitCost, opts.weight);
    const policies = await loadPolicies();
    const inv = await sql<{ shipment_ref: string | null }>`
      select i.shipment_ref from invoice_lines il
      join invoices i on i.id = il.invoice_id
      where il.id = ${opts.lineId}
    `;
    const policy = selectPolicy(policies, {
      shipmentRef: inv[0]?.shipment_ref,
      itemCode: opts.item,
    });
    const suggested = suggestDecision(gp.gpPct, policy, !!opts.quality);
    const decision = opts.decision ?? suggested.decision;
    const status =
      opts.status ??
      (isReleaseDecision(decision)
        ? opts.approve
          ? "approved"
          : "hold"
        : isRejectDecision(decision)
          ? "rejected"
          : "hold");

    const bale = await sql<{ id: number }>`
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
    `;
    const bid = bale[0]!.id;
    const ver = await sql<{ id: number }>`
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
        ${opts.approve ? new Date().toISOString() : null},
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
        values (${bid}, ${ver[0]!.id}, 'seed-manager', ${opts.releaseType}, ${gp.totalQty}, ${gp.totalSales}, 'Rail A — Waigani', ${opts.branch})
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
    grades: { aQty: 120, aValue: 2100, bQty: 80, bValue: 720, cQty: 30, cValue: 211 },
    pricer: "Clerk A",
    status: "released",
    decision: "RELEASE_APPROVED",
    releaseType: "normal",
    approve: true,
  });

  await seedBale({
    number: "04",
    branch: "POM – Waigani",
    date: "2026-08-02",
    item: "M6PKP",
    weight: 45,
    lineId: m6aug.id,
    unitCost: num(m6aug.unit_cost),
    grades: { aQty: 90, aValue: 1620, bQty: 70, bValue: 560, cQty: 40, cValue: 240 },
    pricer: "Clerk A",
    status: "hold",
    decision: "HOLD_RECHECK_PRICING",
  });

  await seedBale({
    number: "05",
    branch: "Lae – Malaita Street",
    date: "2026-08-02",
    item: "M8DEN",
    weight: 50,
    lineId: m8.id,
    unitCost: num(m8.unit_cost),
    grades: { aQty: 100, aValue: 2400, bQty: 60, bValue: 720, cQty: 20, cValue: 160 },
    pricer: "Clerk B",
    status: "approved",
    decision: "RELEASE_APPROVED_WITH_CONTROL",
    releaseType: "controlled",
    approve: true,
  });

  await seedBale({
    number: "06",
    branch: "POM – Waigani",
    date: "2026-08-03",
    item: "K2KID",
    weight: 35,
    lineId: k2.id,
    unitCost: num(k2.unit_cost),
    grades: { aQty: 40, aValue: 720, bQty: 50, bValue: 500, cQty: 45, cValue: 270 },
    pricer: "Clerk A",
    quality: true,
    status: "hold",
    decision: "HOLD_QUALITY_ISSUE",
  });

  await writeAudit("system", "seed", "demo_data_seeded", null, { bales: 4 });

  await sql`
    insert into seed_meta (key, value) values ('demo_data', '1')
    on conflict (key) do update set value = '1', updated_at = now()
  `;

  return { ok: true, seeded: true };
});

async function loadPolicies(): Promise<GpPolicy[]> {
  const sql = await getSql();
  const rows = await sql<{
    id: number;
    name: string;
    shipment_ref: string | null;
    item_code: string | null;
    strong_min: string;
    approved_min: string;
    review_min: string;
    special_min: string | null;
    active: boolean;
  }>`select * from gp_policies order by id`;
  return rows.map((r) => ({
    id: r.id,
    name: r.name,
    shipmentRef: r.shipment_ref,
    itemCode: r.item_code,
    strongMin: num(r.strong_min),
    approvedMin: num(r.approved_min),
    reviewMin: num(r.review_min),
    specialMin: r.special_min == null ? null : num(r.special_min),
    active: r.active,
  }));
}

// ── Profile ─────────────────────────────────────────────────────────────────

export const getMyProfile = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    // Auto-create profile for OAuth users as pricing clerk until admin assigns
    const sql = await getSql();
    const existing = await sql<ProfileRow>`
      select user_id, email, display_name, role, branch, active
      from app_profiles where user_id = ${context.userId} limit 1
    `;
    if (existing[0]) return mapProfile(existing[0]);

    // Try match by email from better-auth user
    const users = await sql<{ id: string; email: string; name: string }>`
      select id, email, name from "user" where id = ${context.userId} limit 1
    `;
    const u = users[0];
    if (!u) throw new Error("User not found");

    const byEmail = await sql<ProfileRow>`
      select user_id, email, display_name, role, branch, active
      from app_profiles where email = ${u.email} limit 1
    `;
    if (byEmail[0]) {
      // Re-link profile to this user id if demo email was pre-seeded under different id
      await sql`
        update app_profiles set user_id = ${context.userId}
        where email = ${u.email}
      `;
      return {
        userId: context.userId,
        email: u.email,
        displayName: byEmail[0].display_name,
        role: byEmail[0].role,
        branch: byEmail[0].branch ?? null,
        active: byEmail[0].active,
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
      role: "pricing_clerk" as Role,
      branch: null,
      active: true,
    };
  });

export const listProfiles = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    const me = await requireProfile(context.userId);
    if (!canManageUsers(me.role) && me.role !== "manager") {
      throw new Error("Not authorized to list users");
    }
    const sql = await getSql();
    const rows = await sql<ProfileRow & { branch: string | null }>`
      select user_id, email, display_name, role, active, branch
      from app_profiles order by role, display_name
    `;
    return rows.map((r) => ({ ...mapProfile(r), branch: r.branch ?? null }));
  });

/**
 * Staff who may be named as the pricer on a bale, for the Process Bale
 * dropdown. Unlike listProfiles this is readable by any signed-in user —
 * a pricing clerk has to be able to pick a colleague's name — but it exposes
 * only display names, never emails or roles.
 */
export const listPricers = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator((d?: { branch?: string }) => d ?? {})
  .handler(async ({ context, data }) => {
    await requireProfile(context.userId);
    const sql = await getSql();
    const rows = await sql<{ display_name: string; role: Role; branch: string | null }>`
      select display_name, role, branch from app_profiles
      where active and role in ('pricing_clerk', 'supervisor', 'manager', 'administrator')
      order by display_name
    `;
    const branch = data.branch?.trim();
    // A blank branch on a profile means the person covers every shop —
    // the administrator, the operations manager, and supervisors who span
    // two shops. Those always appear; everyone else only at their own shop.
    return rows
      .filter((r) => !branch || !r.branch || r.branch === branch)
      .map((r) => r.display_name);
  });

export const updateProfileBranch = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator((d: { userId: string; branch: string | null }) => d)
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canManageUsers(me.role) && me.role !== "manager") {
      throw new Error("Not authorized to assign shops");
    }
    const branch = data.branch?.trim() || null;
    const sql = await getSql();
    const targets = await sql<ProfileRow>`
      select user_id, email, display_name, role, branch, active
      from app_profiles where user_id = ${data.userId} limit 1
    `;
    const target = targets[0];
    if (!target) throw new Error("Profile not found");
    if ((target.branch ?? null) === branch) return { ok: true };

    await sql`update app_profiles set branch = ${branch} where user_id = ${data.userId}`;
    await writeAudit("profile", data.userId, "shop_change", me, {
      old: target.branch ?? null,
      new: branch,
    });
    return { ok: true };
  });

export const updateProfileRole = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator((d: { userId: string; role: Role }) => d)
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canManageUsers(me.role) && me.role !== "manager") {
      throw new Error("Not authorized to assign roles");
    }
    const sql = await getSql();
    const targets = await sql<ProfileRow>`
      select user_id, email, display_name, role, branch, active
      from app_profiles where user_id = ${data.userId} limit 1
    `;
    const target = targets[0];
    if (!target) throw new Error("Profile not found");
    if (target.role === data.role) return { ok: true };

    // Finding 2 — only an administrator may grant or remove the Administrator role.
    // canManageUsers() resolves to administrator; managers are excluded here on purpose.
    if (
      (data.role === "administrator" || target.role === "administrator") &&
      !canManageUsers(me.role)
    ) {
      throw new Error("Only an administrator can assign or remove the Administrator role");
    }

    // Finding 1 — never demote the last active administrator (lockout guard),
    // mirroring the guard already in setProfileActive.
    if (target.role === "administrator" && data.role !== "administrator") {
      const counts = await sql<{ count: number }>`
        select count(*)::int as count from app_profiles
        where role = 'administrator' and active
      `;
      if ((counts[0]?.count ?? 0) <= 1) {
        throw new Error("Cannot change the role of the last active administrator");
      }
    }

    await sql`
      update app_profiles set role = ${data.role} where user_id = ${data.userId}
    `;
    await writeAudit("profile", data.userId, "role_change", me, {
      old: target.role,
      new: data.role,
    });
    return { ok: true };
  });

export const setProfileActive = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator((d: { userId: string; active: boolean }) => d)
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canManageUsers(me.role)) throw new Error("Administrator only");

    const sql = await getSql();
    const targets = await sql<ProfileRow>`
      select user_id, email, display_name, role, branch, active
      from app_profiles where user_id = ${data.userId} limit 1
    `;
    const target = targets[0];
    if (!target) throw new Error("Profile not found");
    if (target.active === data.active) return { ok: true };

    if (!data.active) {
      if (target.role === "administrator") {
        const counts = await sql<{ count: number }>`
          select count(*)::int as count from app_profiles
          where role = 'administrator' and active
        `;
        if ((counts[0]?.count ?? 0) <= 1) {
          throw new Error("Cannot deactivate the last active administrator");
        }
      }
      if (data.userId === me.userId) {
        throw new Error("You cannot deactivate your own profile");
      }
    }

    await sql`
      update app_profiles set active = ${data.active} where user_id = ${data.userId}
    `;
    await writeAudit("profile", data.userId, data.active ? "reactivate" : "deactivate", me, {
      old: target.active,
      new: data.active,
    });
    return { ok: true };
  });

// ── Dashboard ───────────────────────────────────────────────────────────────

export const getDashboard = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    const me = await requireProfile(context.userId);
    const sql = await getSql();
    const seeCost = canSeeCost(me.role);

    const statusCounts = await sql<{ status: string; n: number }>`
      select status, count(*)::int as n from bales group by status
    `;

    const daily = await sql<{
      process_date: string;
      bales: number;
      qty: string;
      sales: string;
    }>`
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

    const byCategory = await sql<{
      item_code: string;
      bales: number;
      avg_gp: string;
      sales: string;
      cost: string;
    }>`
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

    const byBranch = await sql<{
      branch: string;
      bales: number;
      avg_gp: string;
      sales: string;
    }>`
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

    const holds = await sql<{ id: number; bale_number: string; item_code: string; status: string; gp_pct: string }>`
      select b.id, b.bale_number, b.item_code, b.status, v.gp_pct::text
      from bales b
      join bale_versions v on v.bale_id = b.id and v.version = b.current_version
      where b.status in ('hold', 'submitted')
      order by b.id desc
      limit 10
    `;

    const quality = await sql<{ n: number }>`
      select count(*)::int as n from bales where is_quality_exception = true
    `;

    const weekly = {
      costInvested: 0,
      salesReleased: 0,
      expectedGp: 0,
    };
    if (seeCost) {
      const w = await sql<{ cost: string; sales: string; gp: string }>`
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
    } else {
      const w = await sql<{ sales: string }>`
        select coalesce(sum(case when b.status in ('approved','released') then v.total_sales else 0 end), 0)::text as sales
        from bales b
        join bale_versions v on v.bale_id = b.id and (
          v.is_latest_approved = true
          or (v.version = b.current_version and not exists (
            select 1 from bale_versions x where x.bale_id = b.id and x.is_latest_approved = true
          ))
        )
      `;
      weekly.salesReleased = num(w[0]?.sales);
    }

    return {
      profile: me,
      canSeeCost: seeCost,
      statusCounts: Object.fromEntries(statusCounts.map((s) => [s.status, s.n])),
      daily: daily.map((d) => ({
        date: d.process_date,
        bales: d.bales,
        qty: num(d.qty),
        sales: num(d.sales),
      })),
      byCategory: byCategory.map((c) => ({
        itemCode: c.item_code,
        bales: c.bales,
        avgGp: num(c.avg_gp),
        sales: num(c.sales),
        cost: seeCost ? num(c.cost) : undefined,
      })),
      byBranch: byBranch.map((b) => ({
        branch: b.branch,
        bales: b.bales,
        avgGp: num(b.avg_gp),
        sales: num(b.sales),
      })),
      holds: holds.map((h) => ({
        id: h.id,
        baleNumber: h.bale_number,
        itemCode: h.item_code,
        status: h.status,
        gpPct: num(h.gp_pct),
      })),
      qualityExceptions: quality[0]?.n ?? 0,
      weekly,
    };
  });

// ── Suppliers & invoices ────────────────────────────────────────────────────

export const listSuppliers = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    await requireProfile(context.userId);
    const sql = await getSql();
    return sql<{ id: number; name: string; code: string; notes: string | null; active: boolean }>`
      select id, name, code, notes, active from suppliers where active = true order by name
    `;
  });

export const createSupplier = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator((d: { name: string; code: string; notes?: string }) => d)
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canManageInvoices(me.role)) {
      throw new Error("Only accounts, managers or administrators can add suppliers.");
    }
    const name = data.name.trim();
    const code = data.code.trim().toUpperCase();
    if (!name) throw new Error("Supplier name is required.");
    if (!code) throw new Error("Supplier short code is required.");

    const sql = await getSql();
    const existing = await sql<{ id: number; active: boolean }>`
      select id, active from suppliers where upper(code) = ${code} limit 1
    `;
    if (existing[0]) {
      if (existing[0].active) {
        throw new Error(`Supplier code ${code} is already in use.`);
      }
      // Re-activate a previously retired supplier rather than duplicating it.
      await sql`
        update suppliers set active = true, name = ${name}, notes = ${data.notes?.trim() || null}
        where id = ${existing[0].id}
      `;
      await writeAudit("supplier", String(existing[0].id), "reactivated", me, { name, code });
      return { id: existing[0].id };
    }

    const rows = await sql<{ id: number }>`
      insert into suppliers (name, code, notes)
      values (${name}, ${code}, ${data.notes?.trim() || null})
      returning id
    `;
    await writeAudit("supplier", String(rows[0]!.id), "created", me, { name, code });
    return { id: rows[0]!.id };
  });

export const listInvoices = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    const me = await requireProfile(context.userId);
    const sql = await getSql();
    const rows = await sql<{
      id: number;
      invoice_number: string;
      invoice_date: string;
      shipment_ref: string | null;
      container_ref: string | null;
      evidence_note: string | null;
      supplier_name: string;
      supplier_code: string;
      line_count: number;
    }>`
      select i.id, i.invoice_number, i.invoice_date::text, i.shipment_ref, i.container_ref,
        i.evidence_note, s.name as supplier_name, s.code as supplier_code,
        (select count(*)::int from invoice_lines l where l.invoice_id = i.id) as line_count
      from invoices i
      join suppliers s on s.id = i.supplier_id
      order by i.invoice_date desc, i.id desc
    `;
    return { canSeeCost: canSeeCost(me.role), canManage: canManageInvoices(me.role), invoices: rows };
  });

export const getInvoice = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator((d: { id: number }) => d)
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    const sql = await getSql();
    const inv = await sql<{
      id: number;
      invoice_number: string;
      invoice_date: string;
      shipment_ref: string | null;
      container_ref: string | null;
      evidence_note: string | null;
      supplier_id: number;
      supplier_name: string;
      supplier_code: string;
    }>`
      select i.id, i.invoice_number, i.invoice_date::text, i.shipment_ref, i.container_ref,
        i.evidence_note, i.supplier_id, s.name as supplier_name, s.code as supplier_code
      from invoices i join suppliers s on s.id = i.supplier_id
      where i.id = ${data.id}
    `;
    if (!inv[0]) throw new Error("Invoice not found");
    const lines = await sql<{
      id: number;
      item_code: string;
      bale_weight_kg: string | null;
      normal_price: string;
      discounted_price: string;
      gst_status: string;
      freight_adjustment: string;
      landed_cost_adjustment: string;
      effective_date: string;
      unit_cost: string;
      notes: string | null;
    }>`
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
        ...(see
          ? {
              normalPrice: num(l.normal_price),
              discountedPrice: num(l.discounted_price),
              freightAdjustment: num(l.freight_adjustment),
              landedCostAdjustment: num(l.landed_cost_adjustment),
              unitCost: num(l.unit_cost),
            }
          : {}),
      })),
    };
  });

export const createInvoice = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      supplierId: number;
      invoiceNumber: string;
      invoiceDate: string;
      shipmentRef?: string;
      containerRef?: string;
      evidenceNote?: string;
      centreId?: number;
      invoiceTotal?: number;
      supplierRef?: string;
      isImport?: boolean;
      wharfage?: number;
      cartage?: number;
      storage?: number;
      customsDuty?: number;
      otherCharges?: number;
      chargesNote?: string;
      lines: Array<{
        itemCode: string;
        description?: string;
        baleWeightKg?: number;
        normalPrice: number;
        discountedPrice: number;
        gstStatus: string;
        freightAdjustment: number;
        landedCostAdjustment: number;
        effectiveDate: string;
        notes?: string;
        quantityOrdered?: number;
        quantitySupplied?: number;
        lineTotal?: number;
      }>;
    }) => d,
  )
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canManageInvoices(me.role)) throw new Error("Not authorized to maintain invoices");
    if (!data.lines?.length) throw new Error("Invoice requires at least one line");

    const sql = await getSql();
    const inv = await sql<{ id: number }>`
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
    `;
    const invoiceId = inv[0]!.id;

    // Apportion shipment-level landed costs across the lines. Handling charges
    // follow weight (they are levied on bulk); customs duty follows value
    // (PNG Customs assesses on customs value). Each line's share is then
    // expressed per kg so it adds straight onto the supplier rate.
    const lineWeight = (l: (typeof data.lines)[number]) =>
      num(l.quantitySupplied) * num(l.baleWeightKg);
    const byWeightPool = data.isImport
      ? num(data.wharfage) + num(data.cartage) + num(data.storage) + num(data.otherCharges)
      : 0;
    const byValuePool = data.isImport ? num(data.customsDuty) : 0;
    const totalWeight = data.lines.reduce((a, l) => a + lineWeight(l), 0);
    const totalValue = data.lines.reduce((a, l) => a + num(l.lineTotal), 0);

    for (const line of data.lines) {
      const w = lineWeight(line);
      const weightShare = totalWeight > 0 ? w / totalWeight : 0;
      const valueShare = totalValue > 0 ? num(line.lineTotal) / totalValue : 0;
      const lineImportCost = byWeightPool * weightShare + byValuePool * valueShare;
      // Per kg of THIS line's shipped weight; zero when weight is unknown so a
      // missing quantity can never silently inflate cost.
      const importCostPerKg = w > 0 ? Math.round((lineImportCost / w) * 10000) / 10000 : 0;

      const unitCost =
        Math.round(
          (unitCostFromLine({
            discountedPrice: line.discountedPrice,
            freightAdjustment: line.freightAdjustment,
            landedCostAdjustment: line.landedCostAdjustment,
          }) +
            importCostPerKg) *
            10000,
        ) / 10000;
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
      lines: data.lines.length,
    });
    return { id: invoiceId };
  });

export const listInvoiceLinesForItem = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator((d: { itemCode: string }) => d)
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    const sql = await getSql();
    const rows = await sql<{
      id: number;
      item_code: string;
      unit_cost: string;
      effective_date: string;
      invoice_number: string;
      shipment_ref: string | null;
      supplier_code: string;
      bale_weight_kg: string | null;
    }>`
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
      unitCost: see ? num(r.unit_cost) : undefined,
      label: see
        ? `${r.invoice_number} · ${r.shipment_ref ?? "no ship"} · unit K${num(r.unit_cost).toFixed(2)} · eff ${r.effective_date}`
        : `${r.invoice_number} · ${r.shipment_ref ?? "no ship"} · eff ${r.effective_date}`,
    }));
  });

// ── Bales ───────────────────────────────────────────────────────────────────

export const listBales = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator((d?: { status?: string }) => d ?? {})
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    const sql = await getSql();
    const status = data.status?.trim();
    const rows = status
      ? await sql<Record<string, unknown>>`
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
        `
      : await sql<Record<string, unknown>>`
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

    // Management direction, 18 Aug 2026: a pricing clerk or supervisor sees
    // only the shop they are assigned to; manager, accounts, procurement and
    // administrator see all five. Filtered here rather than in SQL so there is
    // one query shape to reason about — the list is in the hundreds of rows.
    // A blank branch still means every shop, so an unassigned account is never
    // shown an empty screen with no explanation.
    const visible =
      canSeeAllBranches(me.role) || !me.branch
        ? rows
        : rows.filter((r) => (r.branch as string) === me.branch);

    return visible.map((r) => {
      const base = {
        id: r.id as number,
        baleNumber: r.bale_number as string,
        branch: r.branch as string,
        processDate: r.process_date as string,
        itemCode: r.item_code as string,
        // The supplier's wording, so a clerk reads "MIXED BALES 45Kg UNIVERSAL"
        // rather than having to know what BUMIX45 means.
        description: (r.description as string | null) ?? null,
        weightKg: num(r.weight_kg),
        status: r.status as string,
        releaseType: r.release_type as string | null,
        isQualityException: r.is_quality_exception as boolean,
        currentVersion: r.current_version as number,
        pricerName: r.pricer_name as string,
        totalQty: num(r.total_qty),
        totalSales: num(r.total_sales),
        gpPct: num(r.gp_pct),
        decision: r.decision as string | null,
        suggestedDecision: r.suggested_decision as string,
        invoiceNumber: r.invoice_number as string,
        shipmentRef: r.shipment_ref as string | null,
      };
      if (canSeeCost(me.role)) {
        return {
          ...base,
          costTotal: num(r.cost_total),
          gpAmount: num(r.gp_amount),
        };
      }
      return base;
    });
  });

export const getBale = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .validator((d: { id: number }) => d)
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    const sql = await getSql();
    const bales = await sql<Record<string, unknown>>`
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

    const versions = await sql<Record<string, unknown>>`
      select * from bale_versions where bale_id = ${data.id} order by version asc
    `;

    const releases = await sql<Record<string, unknown>>`
      select * from releases where bale_id = ${data.id} order by released_at desc
    `;

    const see = canSeeCost(me.role);
    const current = versions.find((v) => v.version === b.current_version) ?? versions[versions.length - 1];

    const whatsapp = current
      ? buildWhatsAppMessage({
          baleNumber: b.bale_number as string,
          itemCode: b.item_code as string,
          description: (b.item_description as string | null) ?? null,
          branch: b.branch as string,
          processDate: b.process_date as string,
          decision: (current.decision || current.suggested_decision) as Decision,
          totalSales: num(current.total_sales),
          gpPct: num(current.gp_pct),
          aQty: num(current.a_qty),
          aReducedQty: current.grade_schema === "cream_abcd_v2" ? undefined : num(current.a_reduced_qty),
          // The policy band message already carries its own guidance ("…—
          // strong. Maintain current pricing and grading."), so it is the whole
          // Issue line and no separate action is appended — that only repeated
          // the same sentence twice.
          issue: ((current.decision_reason || current.notes) as string) || null,
          action: null,
        })
      : "";

    const mapVersion = (v: Record<string, unknown>) => {
      if (v.grade_schema === "cream_abcd_v2" &&
          (v.cream_qty == null || v.cream_value == null || v.d_qty == null)) {
        throw new Error("Five-grade bale version is missing a recorded grade figure.");
      }
      const base = {
        id: v.id as number,
        version: v.version as number,
        gradeSchema: (v.grade_schema as string | null) ?? null,
        creamQty: v.cream_qty == null ? null : num(v.cream_qty),
        creamValue: v.cream_value == null ? null : num(v.cream_value),
        dQty: v.d_qty == null ? null : num(v.d_qty),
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
        suggestedDecision: v.suggested_decision as string,
        decision: v.decision as string | null,
        decisionReason: v.decision_reason as string | null,
        overrideReason: v.override_reason as string | null,
        isQualityException: v.is_quality_exception as boolean,
        submittedBy: v.submitted_by as string,
        submittedAt: v.submitted_at as string,
        approvedBy: v.approved_by as string | null,
        approvedAt: v.approved_at as string | null,
        isLatestApproved: v.is_latest_approved as boolean,
        notes: v.notes as string | null,
      };
      if (see) {
        return { ...base, costTotal: num(v.cost_total), gpAmount: num(v.gp_amount) };
      }
      return base;
    };

    return {
      profile: me,
      canSeeCost: see,
      canRecheck: canRecheck(me.role),
      canApprove: canApprove(me.role),
      canProcess: canProcessBales(me.role),
      bale: {
        id: b.id as number,
        baleNumber: b.bale_number as string,
        branch: b.branch as string,
        processDate: String(b.process_date),
        itemCode: b.item_code as string,
        description: (b.item_description as string | null) ?? null,
        weightKg: num(b.weight_kg),
        status: b.status as string,
        releaseType: b.release_type as string | null,
        isQualityException: b.is_quality_exception as boolean,
        currentVersion: b.current_version as number,
        pricerName: b.pricer_name as string,
        qualityNotes: b.quality_notes as string | null,
        photoNote: b.photo_note as string | null,
        invoiceNumber: b.invoice_number as string,
        shipmentRef: b.shipment_ref as string | null,
        containerRef: b.container_ref as string | null,
        supplierName: b.supplier_name as string,
        supplierCode: b.supplier_code as string,
        costEffectiveDate: b.cost_effective_date as string,
        unitCost: see ? num(b.unit_cost) : undefined,
      },
      versions: versions.map(mapVersion),
      releases: releases.map((r) => ({
        id: r.id as number,
        releasedAt: r.released_at as string,
        approvedBy: r.approved_by as string,
        releaseType: r.release_type as string,
        quantity: num(r.quantity),
        salesValue: num(r.sales_value),
        railAllocation: r.rail_allocation as string | null,
        storeAllocation: r.store_allocation as string | null,
      })),
      whatsapp,
    };
  });

export const createBale = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      baleNumber: string;
      branch: string;
      processDate: string;
      itemCode: string;
      weightKg: number;
      invoiceLineId: number;
      aQty: number;
      aValue: number;
      creamQty: number;
      creamValue: number;
      dQty: number;
      bQty: number;
      bValue: number;
      cQty: number;
      cValue: number;
      qualityNotes?: string;
      pricerName: string;
      photoNote?: string;
      isQualityException?: boolean;
    }) => d,
  )
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canProcessBales(me.role)) throw new Error("Not authorized to process bales");
    if (!data.invoiceLineId) throw new Error("Every bale must link to a specific invoice cost line.");
    if (!data.baleNumber?.trim()) throw new Error("Bale number is required");
    validateFiveGrades(data);

    const sql = await getSql();

    // Bale numbers are a daily sequence per branch. Check it here so the clerk
    // gets a sentence they can act on rather than a raw constraint violation.
    const clash = await sql<{ id: number }>`
      select id from bales
      where branch = ${data.branch}
        and process_date = ${data.processDate}::date
        and bale_number = ${data.baleNumber.trim()}
      limit 1
    `;
    if (clash[0]) {
      throw new Error(
        `Bale ${data.baleNumber.trim()} already exists at ${data.branch} on ${data.processDate}. ` +
          `Use the next number in today's sequence for this shop.`,
      );
    }
    const lines = await sql<{
      id: number;
      item_code: string;
      unit_cost: string;
      invoice_id: number;
    }>`
      select id, item_code, unit_cost::text, invoice_id from invoice_lines where id = ${data.invoiceLineId}
    `;
    if (!lines[0]) throw new Error("Invoice cost line not found — escalate unknown costs.");
    const line = lines[0];
    if (line.item_code.toUpperCase() !== data.itemCode.trim().toUpperCase()) {
      throw new Error("Invoice line item code does not match bale item code.");
    }

    // Consume a stock unit that has landed at this shop (oldest first), so the
    // inland freight paid to get it there lands on this bale's cost. Pricing is
    // never blocked by inventory bookkeeping: if no matching unit has been
    // received, freight is zero and the bale prices exactly as it always did.
    const stockUnit = (
      await sql<{ id: number; unit_number: string; freight_per_kg: string }>`
        select u.id, u.unit_number, u.freight_per_kg::text
        from stock_units u
        join branches b on b.id = u.branch_id
        where u.status = 'at_shop'
          and u.invoice_line_id = ${line.id}
          and b.name = ${data.branch}
        order by u.received_at asc, u.id asc
        limit 1
      `
    )[0];
    const freightPerKg = stockUnit ? num(stockUnit.freight_per_kg) : 0;

    const unitCost = Math.round((num(line.unit_cost) + freightPerKg) * 10000) / 10000;
    const gp = calculateGp(
      {
        creamQty: data.creamQty,
        creamValue: data.creamValue,
        aQty: data.aQty,
        aValue: data.aValue,
        bQty: data.bQty,
        bValue: data.bValue,
        cQty: data.cQty,
        cValue: data.cValue,
      },
      unitCost,
      data.weightKg,
    );

    const inv = await sql<{ shipment_ref: string | null }>`
      select shipment_ref from invoices where id = ${line.invoice_id}
    `;
    const policy = selectPolicy(await loadPolicies(), {
      shipmentRef: inv[0]?.shipment_ref,
      itemCode: data.itemCode,
    });
    const quality = !!data.isQualityException;
    const suggested = suggestDecision(gp.gpPct, policy, quality);

    // Auto-hold when below target (system places on hold)
    let status = "submitted";
    let decision: Decision = suggested.decision;
    if (isHoldDecision(decision) || isRejectDecision(decision) || quality) {
      status = isRejectDecision(decision) ? "rejected" : "hold";
    } else if (isReleaseDecision(decision)) {
      // Still needs management approval before release
      status = "hold";
      // Keep suggested release decision for manager to confirm
    }

    const bale = await sql<{ id: number }>`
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
    `;

    const bid = bale[0]!.id;

    // Retire the physical unit now that it has been priced. Freight is already
    // snapshotted onto the bale above, so a later correction to the transfer
    // cannot silently restate an approved bale's GP.
    if (stockUnit) {
      await sql`update stock_units set status = 'consumed' where id = ${stockUnit.id}`;
    }
    await sql`
      insert into bale_versions (
        bale_id, version, grade_schema, cream_qty, cream_value, d_qty, a_qty, a_value,
        b_qty, b_value, c_qty, c_value,
        total_qty, total_sales, cost_total, gp_amount, gp_pct, a_pct, b_pct, c_pct,
        suggested_decision, decision, decision_reason, is_quality_exception,
        submitted_by, is_latest_approved, notes
      ) values (
        ${bid}, 1, 'cream_abcd_v2', ${data.creamQty}, ${data.creamValue}, ${data.dQty},
        ${data.aQty}, ${data.aValue},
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
      freightPerKg,
    });

    return { id: bid, status, decision, gpPct: gp.gpPct };
  });

export const submitRecheck = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      baleId: number;
      aQty: number;
      aValue: number;
      creamQty: number;
      creamValue: number;
      dQty: number;
      bQty: number;
      bValue: number;
      cQty: number;
      cValue: number;
      notes?: string;
      isQualityException?: boolean;
    }) => d,
  )
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canRecheck(me.role)) throw new Error("Only supervisors/managers can submit rechecks");

    const sql = await getSql();
    const bales = await sql<{
      id: number;
      weight_kg: string;
      item_code: string;
      invoice_line_id: number;
      current_version: number;
      bale_number: string;
    }>`select * from bales where id = ${data.baleId}`;
    if (!bales[0]) throw new Error("Bale not found");
    const bale = bales[0];
    const prior = await sql<{
      grade_schema: string | null;
      a_qty: string; a_value: string;
      b_qty: string; b_value: string;
      c_qty: string; c_value: string;
      a_reduced_qty: string; a_reduced_value: string;
    }>`
      select grade_schema, a_qty::text, a_value::text,
        b_qty::text, b_value::text, c_qty::text, c_value::text,
        a_reduced_qty::text, a_reduced_value::text from bale_versions
      where bale_id = ${data.baleId} and version = ${bale.current_version}
    `;
    if (!prior[0]) throw new Error("Current bale version missing — recheck cannot preserve history.");
    validateFiveGrades(data, prior[0].grade_schema === "cream_abcd_v2" ? undefined : {
      aQty: num(prior[0].a_qty), aValue: num(prior[0].a_value),
      bQty: num(prior[0].b_qty), bValue: num(prior[0].b_value),
      cQty: num(prior[0].c_qty), cValue: num(prior[0].c_value),
    });

    const lines = await sql<{ unit_cost: string; invoice_id: number }>`
      select unit_cost::text, invoice_id from invoice_lines where id = ${bale.invoice_line_id}
    `;
    if (!lines[0]) throw new Error("Linked invoice cost missing — escalate.");

    const unitCost = num(lines[0].unit_cost);
    const gp = calculateGp(
      {
        creamQty: data.creamQty,
        creamValue: data.creamValue,
        aQty: data.aQty,
        aValue: data.aValue,
        bQty: data.bQty,
        bValue: data.bValue,
        cQty: data.cQty,
        cValue: data.cValue,
      },
      unitCost,
      num(bale.weight_kg),
    );

    const inv = await sql<{ shipment_ref: string | null }>`
      select shipment_ref from invoices where id = ${lines[0].invoice_id}
    `;
    const quality = data.isQualityException ?? false;
    const suggested = suggestDecision(
      gp.gpPct,
      selectPolicy(await loadPolicies(), {
        shipmentRef: inv[0]?.shipment_ref,
        itemCode: bale.item_code,
      }),
      quality,
    );

    const nextVersion = bale.current_version + 1;
    // Original version is NEVER overwritten — new version only
    await sql`
      insert into bale_versions (
        bale_id, version, grade_schema, cream_qty, cream_value, d_qty,
        a_qty, a_value, a_reduced_qty, a_reduced_value,
        b_qty, b_value, c_qty, c_value,
        total_qty, total_sales, cost_total, gp_amount, gp_pct, a_pct, b_pct, c_pct,
        suggested_decision, decision, decision_reason, is_quality_exception,
        submitted_by, reviewed_by, reviewed_at, is_latest_approved, notes
      ) values (
        ${data.baleId}, ${nextVersion}, 'cream_abcd_v2', ${data.creamQty}, ${data.creamValue}, ${data.dQty},
        ${data.aQty}, ${data.aValue}, ${prior[0].a_reduced_qty}, ${prior[0].a_reduced_value},
        ${data.bQty}, ${data.bValue}, ${data.cQty}, ${data.cValue},
        ${gp.totalQty}, ${gp.totalSales}, ${gp.costTotal}, ${gp.gpAmount}, ${gp.gpPct},
        ${gp.aPct}, ${gp.bPct}, ${gp.cPct},
        ${suggested.decision}, ${suggested.decision}, ${suggested.message}, ${quality},
        ${me.displayName}, ${me.displayName}, now(), false, ${data.notes ?? suggested.message}
      )
    `;

    const status = isRejectDecision(suggested.decision)
      ? "rejected"
      : isReleaseDecision(suggested.decision)
        ? "hold"
        : "hold";

    await sql`
      update bales set
        current_version = ${nextVersion},
        status = ${status},
        is_quality_exception = ${quality}
      where id = ${data.baleId}
    `;

    await writeAudit("bale", String(data.baleId), "recheck_submitted", me, {
      version: nextVersion,
      gpPct: gp.gpPct,
      decision: suggested.decision,
      note: "Original submission retained in audit/version history",
    });

    return { version: nextVersion, gpPct: gp.gpPct, decision: suggested.decision };
  });

export const approveBale = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      baleId: number;
      decision: Decision;
      releaseType?: ReleaseType;
      overrideReason?: string;
      railAllocation?: string;
      storeAllocation?: string;
      notes?: string;
    }) => d,
  )
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canApprove(me.role)) throw new Error("Only managers can approve release");
    if (!DECISIONS.includes(data.decision)) throw new Error("Invalid decision");

    const sql = await getSql();
    const bales = await sql<{
      id: number;
      current_version: number;
      bale_number: string;
      status: string;
    }>`select id, current_version, bale_number, status from bales where id = ${data.baleId}`;
    if (!bales[0]) throw new Error("Bale not found");

    const vers = await sql<Record<string, unknown>>`
      select * from bale_versions
      where bale_id = ${data.baleId} and version = ${bales[0].current_version}
    `;
    if (!vers[0]) throw new Error("Current version missing");
    const v = vers[0];

    const suggested = v.suggested_decision as Decision;
    const isOverride = data.decision !== suggested;
    if (isOverride && !data.overrideReason?.trim()) {
      throw new Error("A reason is required for every management override.");
    }

    if (isReleaseDecision(data.decision) && !data.releaseType) {
      throw new Error("Release type is required for approved releases.");
    }

    // Clear previous latest-approved flag — versions are never deleted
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
        override_reason = ${isOverride ? data.overrideReason!.trim() : null},
        approved_by = ${me.displayName},
        approved_at = now(),
        is_latest_approved = ${isReleaseDecision(data.decision)}
      where id = ${v.id as number}
    `;

    await sql`
      update bales set
        status = ${status},
        release_type = ${isReleaseDecision(data.decision) ? data.releaseType! : null}
      where id = ${data.baleId}
    `;

    await writeAudit("bale", String(data.baleId), "management_decision", me, {
      decision: data.decision,
      override: isOverride,
      overrideReason: data.overrideReason ?? null,
      version: bales[0].current_version,
    });

    return { status, decision: data.decision };
  });

export const releaseBale = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      baleId: number;
      railAllocation?: string;
      storeAllocation?: string;
      notes?: string;
    }) => d,
  )
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    if (!canApprove(me.role)) throw new Error("Only managers can record rail release");

    const sql = await getSql();
    const bales = await sql<{
      id: number;
      status: string;
      release_type: string | null;
      current_version: number;
    }>`select id, status, release_type, current_version from bales where id = ${data.baleId}`;
    if (!bales[0]) throw new Error("Bale not found");
    if (bales[0].status !== "approved") {
      throw new Error("Bale is not available for release until management approval is recorded.");
    }

    const vers = await sql<{ id: number; total_qty: string; total_sales: string; decision: string }>`
      select id, total_qty::text, total_sales::text, decision from bale_versions
      where bale_id = ${data.baleId} and version = ${bales[0].current_version}
    `;
    if (!vers[0] || !isReleaseDecision(vers[0].decision as Decision)) {
      throw new Error("Latest approved version is not a release decision.");
    }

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
      store: data.storeAllocation,
    });

    // Publish the day's releases into the toptown-ops structured-records
    // pipeline (ops/CEO dashboards). Never blocks the release itself.
    try {
      const info = await sql<{ branch: string; d: string }>`
        select b.branch, current_date::text as d from bales b where b.id = ${data.baleId}
      `;
      if (info[0]) {
        const { exportStructuredRelease } = await import("./structured-export");
        await exportStructuredRelease(info[0].branch, info[0].d);
      }
    } catch (err) {
      console.error("[structured-export] failed (release itself succeeded):", err);
    }

    return { ok: true };
  });

// ── Policies ────────────────────────────────────────────────────────────────

export const listPolicies = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    const me = await requireProfile(context.userId);
    return { canManage: canManageRules(me.role), policies: await loadPolicies() };
  });

export const upsertPolicy = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      id?: number;
      name: string;
      shipmentRef?: string;
      itemCode?: string;
      strongMin: number;
      approvedMin: number;
      reviewMin: number;
      specialMin?: number | null;
      active: boolean;
      notes?: string;
    }) => d,
  )
  .handler(async ({ context, data }) => {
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
    const rows = await sql<{ id: number }>`
      insert into gp_policies (
        name, shipment_ref, item_code, strong_min, approved_min, review_min, special_min, active, notes
      ) values (
        ${data.name}, ${data.shipmentRef?.trim() || null}, ${data.itemCode?.trim() || null},
        ${data.strongMin}, ${data.approvedMin}, ${data.reviewMin}, ${data.specialMin ?? null},
        ${data.active}, ${data.notes ?? null}
      ) returning id
    `;
    await writeAudit("policy", String(rows[0]!.id), "created", me, data);
    return { id: rows[0]!.id };
  });

// ── Audit ───────────────────────────────────────────────────────────────────

export const listAudit = createServerFn({ method: "GET" })
  .middleware([authMiddleware])
  .handler(async ({ context }) => {
    const me = await requireProfile(context.userId);
    if (!canSeeCost(me.role) && me.role !== "supervisor") {
      // pricing clerks can see limited audit of their own submissions via bale detail
      // Full audit for management roles
      if (me.role === "pricing_clerk") throw new Error("Audit log requires elevated access");
    }
    const sql = await getSql();
    const rows = await sql<{
      id: number;
      entity_type: string;
      entity_id: string;
      action: string;
      actor_name: string | null;
      details: string | null;
      created_at: string;
    }>`
      select id, entity_type, entity_id, action, actor_name, details, created_at::text
      from audit_log order by id desc limit 200
    `;
    return rows.map((r) => ({
      id: r.id,
      entityType: r.entity_type,
      entityId: r.entity_id,
      action: r.action,
      actorName: r.actor_name,
      details: r.details,
      createdAt: r.created_at,
    }));
  });

// ── Preview GP (client form) ────────────────────────────────────────────────

export const previewGp = createServerFn({ method: "POST" })
  .middleware([authMiddleware])
  .validator(
    (d: {
      invoiceLineId: number;
      weightKg: number;
      creamQty: number;
      creamValue: number;
      aQty: number;
      aValue: number;
      bQty: number;
      bValue: number;
      cQty: number;
      cValue: number;
      itemCode: string;
      isQualityException?: boolean;
    }) => d,
  )
  .handler(async ({ context, data }) => {
    const me = await requireProfile(context.userId);
    const sql = await getSql();
    const lines = await sql<{ unit_cost: string; invoice_id: number; item_code: string }>`
      select unit_cost::text, invoice_id, item_code from invoice_lines where id = ${data.invoiceLineId}
    `;
    if (!lines[0]) throw new Error("Select a valid invoice cost line — never assume cost.");
    const unitCost = num(lines[0].unit_cost);
    const gp = calculateGp(
      {
        creamQty: data.creamQty,
        creamValue: data.creamValue,
        aQty: data.aQty,
        aValue: data.aValue,
        bQty: data.bQty,
        bValue: data.bValue,
        cQty: data.cQty,
        cValue: data.cValue,
      },
      unitCost,
      data.weightKg,
    );
    const inv = await sql<{ shipment_ref: string | null }>`
      select shipment_ref from invoices where id = ${lines[0].invoice_id}
    `;
    const suggested = suggestDecision(
      gp.gpPct,
      selectPolicy(await loadPolicies(), {
        shipmentRef: inv[0]?.shipment_ref,
        itemCode: data.itemCode,
      }),
      !!data.isQualityException,
    );

    return {
      ...gp,
      unitCost: canSeeCost(me.role) ? unitCost : undefined,
      costTotal: canSeeCost(me.role) ? gp.costTotal : undefined,
      gpAmount: canSeeCost(me.role) ? gp.gpAmount : undefined,
      suggestedDecision: suggested.decision,
      band: suggested.band,
      message: suggested.message,
    };
  });
