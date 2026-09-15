import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/page-help-BKBQxua-.js
var import_jsx_runtime = require_jsx_runtime();
/**
* Collapsible "how to use this page" help, shown in place rather than in a
* separate document nobody has to hand.
*
* Deliberately a plain <details> element: it needs no state, no JavaScript to
* open, and it works on every phone in the shops regardless of connection.
* Closed by default so it never gets in the way of someone who already knows
* what they are doing.
*
* Written for staff for whom English is often a second language: one action
* per line, short sentences, no jargon. Keep it that way when editing.
*/
function PageHelp({ title = "How to use this page", steps, warning }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("details", {
		className: "rounded-lg border border-border bg-muted/20 px-4 py-3 [&_summary::-webkit-details-marker]:hidden",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("summary", {
				className: "cursor-pointer select-none text-sm font-medium text-foreground",
				children: [title, /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
					className: "ml-2 text-xs font-normal text-muted-foreground",
					children: "(tap to open)"
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("ol", {
				className: "mt-3 space-y-2 text-sm text-muted-foreground",
				children: steps.map((s, i) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("li", {
					className: "flex gap-2.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						className: "shrink-0 font-medium text-foreground",
						children: [i + 1, "."]
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: s })]
				}, i))
			}),
			warning && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "mt-3 rounded-md border border-warning/40 bg-warning/5 px-3 py-2 text-xs text-warning",
				children: warning
			})
		]
	});
}
/** Steps shown on Process Bale, for pricing clerks. */
var PROCESS_BALE_STEPS = [
	"Pick your shop and the date you are pricing the bale.",
	"Leave the bale number as suggested. It is the next number for your shop that day.",
	"Choose your bale from the item list. Check the “in stock here” count and pick the item you actually opened.",
	"Put your name in the Pricer box.",
	"Enter A, B and C — the quantity and the TOTAL value for each grade, not the price of one piece.",
	"Reduced A is part of your A grade, not extra.",
	"Tick Quality exception only if the goods are genuinely poor. It stops the bale however good the margin is.",
	"Submit. If the page changes by itself and shows your bale, it saved.",
	"Follow the decision the system gives. It is an instruction, not a suggestion."
];
var PROCESS_BALE_WARNING = "If your bale is not in the item list, stop and tell your supervisor. Never pick a different item to get around it — the cost and the GP would both be wrong.";
/** Steps shown on the bale detail page, for supervisors doing a recheck. */
var RECHECK_STEPS = [
	"Read the GP%, the grade breakdown, and the average price per piece for A, B and C.",
	"Check the counts against the clerk’s sheet.",
	"Check the goods themselves. A grade is normally about K12, or K8 for faded, oversized or old-fashion items.",
	"A should be priced higher than B, and B higher than C.",
	"Look for B or C items sitting in the A grade.",
	"Enter the corrected figures in the Supervisor recheck panel, write your reason in the notes, and submit the revised version.",
	"If the pricing was already right, say so in the notes and submit it as it stands. That is a proper answer.",
	"You do not approve or release. Management does that after your recheck."
];
/** Steps shown on Register supplier invoice, for accounts. */
var INVOICE_STEPS = [
	"Choose the supplier and enter the invoice number and date exactly as they appear on the document.",
	"Allocate the invoice to the centre that received the goods — Lae or Port Moresby.",
	"Add one line per item. Enter the item code, the description as the supplier wrote it, and the bale weight.",
	"Enter the cost PER KILOGRAM. A K775 bale weighing 45 kg is 775 ÷ 45 = 17.2222.",
	"Check the cost-per-bale figure shown under each line. If it does not match the supplier's document, the rate is wrong.",
	"Enter the quantity ordered and the quantity actually supplied. A gap between them is a short shipment and should be visible.",
	"For an imported shipment, tick Import and enter wharfage, cartage, storage and customs duty once for the whole shipment. The system spreads them across the lines.",
	"Check that the entered lines add up to the invoice total shown on the document before saving."
];
var INVOICE_WARNING = "Every price on this page is per kilogram, not per bale. Entering a per-bale figure overstates the cost by the bale weight — it happened on the first real invoice and made a K775 bale look like K34,875.";
/** Steps shown on Stock & transfers, for accounts and procurement. */
var STOCK_STEPS = [
	"Receive first, transfer second. Stock is booked into a centre, then moved to a shop.",
	"To receive: choose the invoice cost line, the centre, and how many bales arrived. One row is created per physical bale.",
	"You cannot receive more bales than the invoice says were supplied.",
	"To transfer: select the units, choose the shop, and enter the freight actually paid for that movement.",
	"Freight is spread across the weight moved and added to the cost of those bales. Leave it at zero only when the movement genuinely cost nothing — for example stock already standing at the shop.",
	"A shop can only be supplied by the centre that serves it. Waigani is served by Port Moresby; the rest by Lae.",
	"Put the delivery note or reference in the reference box so the movement can be traced later."
];
var STOCK_WARNING = "Freight left at zero makes every bale priced from that stock look more profitable than it was. If cartage was paid, enter it here — it cannot be added afterwards without restating the bales.";
/** Steps shown on the approvals queue, for managers. */
var APPROVAL_STEPS = [
	"Bales below target hold automatically. They wait here until someone decides.",
	"Open the bale and read the GP%, the grade breakdown and the average price per piece before deciding.",
	"A supervisor's recheck creates a new version. Approve against the latest version, not the original.",
	"Choose the decision that matches what you are actually doing — approve, approve with control, hold for recheck, or reject.",
	"If you release a bale as a deliberate loss-leader, choose the BAIT release type. Do not record it only in the reason box, or it will be counted as a normal result when suppliers are reviewed.",
	"Any decision that differs from the system's suggestion needs a reason. Write it for someone reading it in six months.",
	"Record the rail release once the bale physically goes out."
];
var APPROVAL_WARNING = "Release is a management action and it is final in the record. A bale released below cost stays in the figures as a loss unless it was marked as a bait bale.";
//#endregion
export { PROCESS_BALE_STEPS as a, RECHECK_STEPS as c, INVOICE_WARNING as i, STOCK_STEPS as l, APPROVAL_WARNING as n, PROCESS_BALE_WARNING as o, INVOICE_STEPS as r, PageHelp as s, APPROVAL_STEPS as t, STOCK_WARNING as u };
