//#region node_modules/.nitro/vite/services/ssr/assets/gp-CHeo_wqJ.js
/** Never invent cost — unitCost must come from a linked invoice line. */
function calculateGp(grades, unitCost, weightKg) {
	if (!Number.isFinite(unitCost) || unitCost < 0) throw new Error("Unknown cost — escalate; do not assume a cost.");
	if (!Number.isFinite(weightKg) || weightKg <= 0) throw new Error("Bale weight must be greater than zero.");
	const totalQty = grades.aQty + grades.bQty + grades.cQty;
	const totalSales = grades.aValue + grades.bValue + grades.cValue;
	const costTotal = round2(unitCost * weightKg);
	const gpAmount = round2(totalSales - costTotal);
	const gpPct = totalSales > 0 ? round4(gpAmount / totalSales * 100) : 0;
	const aPct = totalQty > 0 ? round4(grades.aQty / totalQty * 100) : 0;
	const bPct = totalQty > 0 ? round4(grades.bQty / totalQty * 100) : 0;
	const cPct = totalQty > 0 ? round4(grades.cQty / totalQty * 100) : 0;
	return {
		totalQty: round3(totalQty),
		totalSales: round2(totalSales),
		costTotal,
		gpAmount,
		gpPct,
		aPct,
		bPct,
		cPct,
		avgA: grades.aQty > 0 ? round2(grades.aValue / grades.aQty) : 0,
		avgB: grades.bQty > 0 ? round2(grades.bValue / grades.bQty) : 0,
		avgC: grades.cQty > 0 ? round2(grades.cValue / grades.cQty) : 0
	};
}
function unitCostFromLine(input) {
	const unit = input.discountedPrice + input.freightAdjustment + input.landedCostAdjustment;
	if (!Number.isFinite(unit) || unit < 0) throw new Error("Invalid unit cost — check invoice line prices.");
	return round4(unit);
}
/** Pick the most specific active policy: shipment+item > shipment > item > default. */
function selectPolicy(policies, opts) {
	const active = policies.filter((p) => p.active);
	if (active.length === 0) return null;
	const ship = opts.shipmentRef?.trim() || null;
	const item = opts.itemCode?.trim() || null;
	const score = (p) => {
		let s = 0;
		if (p.shipmentRef && ship && p.shipmentRef === ship) s += 4;
		else if (p.shipmentRef) return -1;
		if (p.itemCode && item && p.itemCode === item) s += 2;
		else if (p.itemCode) return -1;
		return s;
	};
	return active.map((p) => ({
		p,
		s: score(p)
	})).filter((x) => x.s >= 0).sort((a, b) => b.s - a.s || a.p.id - b.p.id)[0]?.p ?? null;
}
function suggestDecision(gpPct, policy, qualityIssue) {
	if (qualityIssue) return {
		decision: "HOLD_QUALITY_ISSUE",
		band: "quality",
		message: "Poor-quality stock — controlled exception path required."
	};
	const strong = policy?.strongMin ?? 40;
	const approved = policy?.approvedMin ?? 30;
	const review = policy?.reviewMin ?? 25;
	const special = policy?.specialMin;
	if (special != null && gpPct < special) return {
		decision: "HOLD_RECHECK_PRICING",
		band: "special",
		message: `Shipment control requires minimum ${special}% GP (policy: ${policy?.name ?? "default"}).`
	};
	if (gpPct >= strong) return {
		decision: "RELEASE_APPROVED",
		band: "strong",
		message: `GP ≥ ${strong}% — strong. Maintain current pricing and grading.`
	};
	if (gpPct >= approved) return {
		decision: "RELEASE_APPROVED_WITH_CONTROL",
		band: "control",
		message: `GP ${approved}–${strong - .01}% — approved with control.`
	};
	if (gpPct >= review) return {
		decision: "HOLD_RECHECK_PRICING",
		band: "review",
		message: `GP ${review}–${approved - .01}% — review pricing or grading.`
	};
	return {
		decision: "HOLD_RECHECK_PRICING",
		band: "hold",
		message: `GP below ${review}% — hold or reject.`
	};
}
function formatKina(n) {
	return `K${n.toLocaleString("en-PG", {
		minimumFractionDigits: 2,
		maximumFractionDigits: 2
	})}`;
}
function formatPct(n, digits = 2) {
	return `${n.toFixed(digits)}%`;
}
/**
* Builds the shareable bale message (WhatsApp).
*
* Format fixed by management, 8 Aug 2026:
*
*   Bale #01 – BUREFLEC – REFLECTORS
*   Lae – Malaita Street | 2026-08-08
*   APPROVED WITH CONTROL
*   Sales: K1,538.00
*   GP: 60.99%
*   Issue: GP 30-39.99% - approved with control.
*
* Supplier cost and GP amount are deliberately absent: these messages are
* forwarded outside the system and landed cost must not travel with them.
* Note that sales and GP% together still imply cost by arithmetic, so this
* message is written for supervisors and above.
*/
function buildWhatsAppMessage(input) {
	const decisionLine = input.decision === "RELEASE_APPROVED" ? "APPROVED FOR RELEASE" : input.decision === "RELEASE_APPROVED_WITH_CONTROL" ? "APPROVED WITH CONTROL" : input.decision === "REJECT_DO_NOT_RELEASE" ? "REJECT — DO NOT RELEASE" : input.decision === "HOLD_QUALITY_ISSUE" ? "HOLD — QUALITY ISSUE" : input.decision === "HOLD_RECHECK_GRADING" ? "HOLD — RECHECK GRADING" : "HOLD — RECHECK PRICING";
	const label = input.description ? `${input.itemCode} – ${input.description}` : input.itemCode;
	const lines = [`Bale #${input.baleNumber} – ${label}`];
	const header = [input.branch, input.processDate].filter(Boolean).join(" | ");
	if (header) lines.push(header);
	lines.push(decisionLine);
	lines.push(`Sales: ${formatKina(input.totalSales)}`);
	lines.push(`GP: ${formatPct(input.gpPct)}`);
	if (input.aReducedQty != null && input.aReducedQty > 0 && input.aQty != null) lines.push(`A Grade split: ${input.aQty - input.aReducedQty} full price / ${input.aReducedQty} reduced A price`);
	if (input.issue) lines.push(`Issue: ${input.issue}`);
	if (input.action) lines.push(input.action);
	return lines.join("\n");
}
function round2(n) {
	return Math.round(n * 100) / 100;
}
function round3(n) {
	return Math.round(n * 1e3) / 1e3;
}
function round4(n) {
	return Math.round(n * 1e4) / 1e4;
}
//#endregion
export { suggestDecision as a, selectPolicy as i, calculateGp as n, unitCostFromLine as o, formatKina as r, buildWhatsAppMessage as t };
