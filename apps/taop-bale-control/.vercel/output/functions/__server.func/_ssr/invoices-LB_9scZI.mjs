import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { f as Outlet, g as Link, l as useRouterState } from "../_libs/@tanstack/react-router+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { a as CardTitle, i as CardHeader, n as CardContent, o as Button, r as CardDescription, t as Card, x as listInvoices } from "./card-BCChUMM2.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DTA9wwqi.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/invoices-LB_9scZI.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function InvoicesPage() {
	if (useRouterState({ select: (s) => s.location.pathname }).replace(/\/+$/, "") !== "/invoices") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Outlet, {});
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(InvoicesBody, {}) }) });
}
function InvoicesBody() {
	const [data, setData] = (0, import_react.useState)(null);
	const [err, setErr] = (0, import_react.useState)(null);
	(0, import_react.useEffect)(() => {
		listInvoices().then(setData).catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
	}, []);
	if (err) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-danger",
		children: err
	});
	if (!data) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-muted-foreground animate-pulse",
		children: "Loading invoices…"
	});
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "space-y-6",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "flex flex-col sm:flex-row sm:items-end justify-between gap-3",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", {
					className: "text-xl font-semibold tracking-tight",
					children: "Supplier invoice & cost registry"
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
					className: "text-sm text-muted-foreground mt-1",
					children: "Costs are per invoice — never a permanent price per item. Each bale links to an exact invoice line."
				})] }), data.canManage && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
					asChild: true,
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Link, {
						to: "/invoices/new",
						children: "Register invoice"
					})
				})]
			}),
			!data.canSeeCost && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "rounded-lg border border-warning/30 bg-warning/5 px-4 py-3 text-sm text-warning",
				children: "Supplier cost is hidden for your role. You can still process bales by selecting the invoice reference."
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-2",
				children: [data.invoices.map((inv) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Link, {
					to: "/invoices/$id",
					params: { id: String(inv.id) },
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, {
						className: "hover:bg-accent/30 transition-colors mb-2",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, {
							className: "pb-2",
							children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "flex items-start justify-between gap-3",
								children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, {
									className: "text-base",
									children: inv.invoice_number
								}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardDescription, { children: [
									inv.supplier_name,
									" (",
									inv.supplier_code,
									") · ",
									inv.invoice_date
								] })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
									className: "text-xs text-muted-foreground tabular",
									children: [inv.line_count, " lines"]
								})]
							})
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
							className: "text-xs text-muted-foreground flex flex-wrap gap-x-4 gap-y-1",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: ["Shipment: ", inv.shipment_ref ?? "—"] }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: ["Container: ", inv.container_ref ?? "—"] }),
								inv.evidence_note && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: ["Evidence: ", inv.evidence_note] })
							]
						})]
					})
				}, inv.id)), data.invoices.length === 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
					className: "text-sm text-muted-foreground",
					children: "No invoices registered yet."
				})]
			})
		]
	});
}
//#endregion
export { InvoicesPage as component };
