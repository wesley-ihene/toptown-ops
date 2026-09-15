export const ROLES = [
  "pricing_clerk",
  "supervisor",
  "manager",
  "accounts",
  "procurement",
  "administrator",
] as const;

export type Role = (typeof ROLES)[number];

export const ROLE_LABELS: Record<Role, string> = {
  pricing_clerk: "Pricing Clerk",
  supervisor: "Supervisor",
  manager: "Manager",
  accounts: "Accounts",
  procurement: "Procurement",
  administrator: "Administrator",
};

export const DECISIONS = [
  "RELEASE_APPROVED",
  "RELEASE_APPROVED_WITH_CONTROL",
  "HOLD_RECHECK_PRICING",
  "HOLD_RECHECK_GRADING",
  "HOLD_QUALITY_ISSUE",
  "REJECT_DO_NOT_RELEASE",
] as const;

export type Decision = (typeof DECISIONS)[number];

export const DECISION_LABELS: Record<Decision, string> = {
  RELEASE_APPROVED: "RELEASE — APPROVED",
  RELEASE_APPROVED_WITH_CONTROL: "RELEASE — APPROVED WITH CONTROL",
  HOLD_RECHECK_PRICING: "HOLD — RECHECK PRICING",
  HOLD_RECHECK_GRADING: "HOLD — RECHECK GRADING",
  HOLD_QUALITY_ISSUE: "HOLD — QUALITY ISSUE",
  REJECT_DO_NOT_RELEASE: "REJECT / DO NOT RELEASE",
};

export const RELEASE_TYPES = [
  "normal",
  "controlled",
  "bait",
  "quality_exception",
] as const;

export type ReleaseType = (typeof RELEASE_TYPES)[number];

export const RELEASE_TYPE_LABELS: Record<ReleaseType, string> = {
  normal: "Normal release",
  controlled: "Controlled release",
  bait: "Bait bale",
  quality_exception: "Quality exception",
};

export const GST_STATUSES = ["inclusive", "exclusive", "exempt"] as const;
export type GstStatus = (typeof GST_STATUSES)[number];

/** TopTown Clothing shops (per SOP, Aug 2026). */
export const BRANCHES = [
  "POM – Waigani",
  "Goroka – Bena Road",
  "Goroka – Luvalave",
  "Lae – Malaita Street",
  "Lae – 5th Street",
] as const;

export type AppProfile = {
  userId: string;
  email: string;
  displayName: string;
  role: Role;
  /** The shop this person works at. Null means every shop. */
  branch: string | null;
  active: boolean;
};

/**
 * Who sees every shop's bales, and who sees only their own.
 *
 * Management direction, 18 Aug 2026: a pricing clerk or supervisor sees only
 * the shop they are assigned to. Anything else invites one shop copying
 * another's prices, which defeats pricing to your own customers.
 *
 * A blank branch still means every shop — the same convention the Pricer
 * dropdown uses — so an unassigned account is never left with a blank screen.
 */
export function canSeeAllBranches(role: Role): boolean {
  return (
    role === "manager" ||
    role === "accounts" ||
    role === "procurement" ||
    role === "administrator"
  );
}

export type CostFields = {
  normalPrice: number;
  discountedPrice: number;
  freightAdjustment: number;
  landedCostAdjustment: number;
  unitCost: number;
  costTotal: number;
  gpAmount: number;
};

export function canSeeCost(role: Role): boolean {
  return (
    role === "manager" ||
    role === "accounts" ||
    role === "procurement" ||
    role === "administrator"
  );
}

export function canManageInvoices(role: Role): boolean {
  return role === "accounts" || role === "administrator" || role === "manager";
}

/**
 * Receiving stock into a centre and transferring it out to a shop.
 * Procurement is included here (unlike invoice maintenance) because moving
 * physical stock is their job; they still cannot alter supplier cost.
 */
export function canManageStock(role: Role): boolean {
  return (
    role === "accounts" ||
    role === "procurement" ||
    role === "manager" ||
    role === "administrator"
  );
}

export function canProcessBales(role: Role): boolean {
  return (
    role === "pricing_clerk" ||
    role === "supervisor" ||
    role === "manager" ||
    role === "administrator"
  );
}

export function canRecheck(role: Role): boolean {
  return role === "supervisor" || role === "manager" || role === "administrator";
}

export function canApprove(role: Role): boolean {
  return role === "manager" || role === "administrator";
}

export function canManageRules(role: Role): boolean {
  return role === "administrator" || role === "manager";
}

export function canManageUsers(role: Role): boolean {
  return role === "administrator";
}

export function isHoldDecision(d: Decision): boolean {
  return (
    d === "HOLD_RECHECK_PRICING" ||
    d === "HOLD_RECHECK_GRADING" ||
    d === "HOLD_QUALITY_ISSUE"
  );
}

export function isReleaseDecision(d: Decision): boolean {
  return d === "RELEASE_APPROVED" || d === "RELEASE_APPROVED_WITH_CONTROL";
}

export function isRejectDecision(d: Decision): boolean {
  return d === "REJECT_DO_NOT_RELEASE";
}
