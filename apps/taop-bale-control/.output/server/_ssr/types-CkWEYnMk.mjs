//#region node_modules/.nitro/vite/services/ssr/assets/types-CkWEYnMk.js
var ROLES = [
	"pricing_clerk",
	"supervisor",
	"manager",
	"accounts",
	"procurement",
	"administrator"
];
var ROLE_LABELS = {
	pricing_clerk: "Pricing Clerk",
	supervisor: "Supervisor",
	manager: "Manager",
	accounts: "Accounts",
	procurement: "Procurement",
	administrator: "Administrator"
};
var DECISIONS = [
	"RELEASE_APPROVED",
	"RELEASE_APPROVED_WITH_CONTROL",
	"HOLD_RECHECK_PRICING",
	"HOLD_RECHECK_GRADING",
	"HOLD_QUALITY_ISSUE",
	"REJECT_DO_NOT_RELEASE"
];
var DECISION_LABELS = {
	RELEASE_APPROVED: "RELEASE — APPROVED",
	RELEASE_APPROVED_WITH_CONTROL: "RELEASE — APPROVED WITH CONTROL",
	HOLD_RECHECK_PRICING: "HOLD — RECHECK PRICING",
	HOLD_RECHECK_GRADING: "HOLD — RECHECK GRADING",
	HOLD_QUALITY_ISSUE: "HOLD — QUALITY ISSUE",
	REJECT_DO_NOT_RELEASE: "REJECT / DO NOT RELEASE"
};
var RELEASE_TYPES = [
	"normal",
	"controlled",
	"bait",
	"quality_exception"
];
var RELEASE_TYPE_LABELS = {
	normal: "Normal release",
	controlled: "Controlled release",
	bait: "Bait bale",
	quality_exception: "Quality exception"
};
var GST_STATUSES = [
	"inclusive",
	"exclusive",
	"exempt"
];
/** TopTown Clothing shops (per SOP, Aug 2026). */
var BRANCHES = [
	"POM – Waigani",
	"Goroka – Bena Road",
	"Goroka – Luvalave",
	"Lae – Malaita Street",
	"Lae – 5th Street"
];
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
function canSeeAllBranches(role) {
	return role === "manager" || role === "accounts" || role === "procurement" || role === "administrator";
}
function canSeeCost(role) {
	return role === "manager" || role === "accounts" || role === "procurement" || role === "administrator";
}
function canManageInvoices(role) {
	return role === "accounts" || role === "administrator" || role === "manager";
}
/**
* Receiving stock into a centre and transferring it out to a shop.
* Procurement is included here (unlike invoice maintenance) because moving
* physical stock is their job; they still cannot alter supplier cost.
*/
function canManageStock(role) {
	return role === "accounts" || role === "procurement" || role === "manager" || role === "administrator";
}
function canProcessBales(role) {
	return role === "pricing_clerk" || role === "supervisor" || role === "manager" || role === "administrator";
}
function canRecheck(role) {
	return role === "supervisor" || role === "manager" || role === "administrator";
}
function canApprove(role) {
	return role === "manager" || role === "administrator";
}
function canManageRules(role) {
	return role === "administrator" || role === "manager";
}
function canManageUsers(role) {
	return role === "administrator";
}
function isHoldDecision(d) {
	return d === "HOLD_RECHECK_PRICING" || d === "HOLD_RECHECK_GRADING" || d === "HOLD_QUALITY_ISSUE";
}
function isReleaseDecision(d) {
	return d === "RELEASE_APPROVED" || d === "RELEASE_APPROVED_WITH_CONTROL";
}
function isRejectDecision(d) {
	return d === "REJECT_DO_NOT_RELEASE";
}
//#endregion
export { canSeeCost as _, RELEASE_TYPES as a, isReleaseDecision as b, ROLE_LABELS as c, canManageRules as d, canManageStock as f, canSeeAllBranches as g, canRecheck as h, GST_STATUSES as i, canApprove as l, canProcessBales as m, DECISIONS as n, RELEASE_TYPE_LABELS as o, canManageUsers as p, DECISION_LABELS as r, ROLES as s, BRANCHES as t, canManageInvoices as u, isHoldDecision as v, isRejectDecision as y };
