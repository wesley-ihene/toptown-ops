import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { g as Link } from "../_libs/@tanstack/react-router+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { a as CardTitle, b as listBales, i as CardHeader, n as CardContent, r as CardDescription, t as Card } from "./card-BCChUMM2.mjs";
import { r as formatKina } from "./gp-CHeo_wqJ.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DQqZFPLQ.mjs";
import { n as APPROVAL_WARNING, s as PageHelp, t as APPROVAL_STEPS } from "./page-help-BKBQxua-.mjs";
import { n as GpBadge, r as StatusBadge, t as DecisionBadge } from "./status-badge-DTonMklg.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/approvals-BBRMKXnQ.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function ApprovalsPage() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ApprovalsBody, {}) }) });
}
function ApprovalsBody() {
	const [rows, setRows] = (0, import_react.useState)([]);
	const [err, setErr] = (0, import_react.useState)(null);
	(0, import_react.useEffect)(() => {
		Promise.all([
			listBales({ data: { status: "hold" } }),
			listBales({ data: { status: "submitted" } }),
			listBales({ data: { status: "approved" } })
		]).then(([h, s, a]) => setRows([
			...h,
			...s,
			...a
		])).catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
	}, []);
	if (err) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-danger",
		children: err
	});
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "space-y-6",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", {
				className: "text-xl font-semibold tracking-tight",
				children: "Recheck & approval queue"
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "text-sm text-muted-foreground mt-1",
				children: "Below-target bales auto-hold. Supervisor rechecks create new versions. Management approves release."
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(PageHelp, {
				steps: APPROVAL_STEPS,
				warning: APPROVAL_WARNING
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Queue" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Hold, submitted, and approved-awaiting-rail" })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "space-y-2",
				children: [rows.map((b) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Link, {
					to: "/bales/$id",
					params: { id: String(b.id) },
					className: "flex flex-col sm:flex-row sm:items-center justify-between gap-3 rounded-lg border border-border px-3 py-3 hover:bg-accent/40 transition-colors",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "font-medium text-sm",
						children: [
							"Bale #",
							b.baleNumber,
							" · ",
							b.itemCode,
							b.description ? ` – ${b.description}` : "",
							" · ",
							b.branch
						]
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "flex flex-wrap gap-2 mt-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: b.status }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(DecisionBadge, { decision: b.decision })]
					})] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "text-right space-y-1",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(GpBadge, { gpPct: b.gpPct }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "text-xs text-muted-foreground tabular",
							children: [formatKina(b.totalSales), " sales"]
						})]
					})]
				}, b.id)), rows.length === 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
					className: "text-sm text-muted-foreground",
					children: "Queue is clear."
				})]
			})] })
		]
	});
}
//#endregion
export { ApprovalsPage as component };
