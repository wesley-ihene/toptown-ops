import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { f as Outlet, g as Link, l as useRouterState } from "../_libs/@tanstack/react-router+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { b as listBales, n as CardContent, o as Button, t as Card } from "./card-BCChUMM2.mjs";
import { r as formatKina } from "./gp-CHeo_wqJ.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DTA9wwqi.mjs";
import { n as GpBadge, r as StatusBadge, t as DecisionBadge } from "./status-badge-hGVH9_8P.mjs";
import { t as Select } from "./select-Qnm5WtK3.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/bales-BZHHDHlT.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function BalesPage() {
	if (useRouterState({ select: (s) => s.location.pathname }).replace(/\/+$/, "") !== "/bales") return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Outlet, {});
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(BalesBody, {}) }) });
}
function BalesBody() {
	const [status, setStatus] = (0, import_react.useState)("");
	const [rows, setRows] = (0, import_react.useState)([]);
	const [err, setErr] = (0, import_react.useState)(null);
	(0, import_react.useEffect)(() => {
		listBales({ data: status ? { status } : {} }).then(setRows).catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
	}, [status]);
	if (err) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-danger",
		children: err
	});
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "space-y-6",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "flex flex-col sm:flex-row sm:items-end justify-between gap-3",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", {
					className: "text-xl font-semibold tracking-tight",
					children: "Bale history"
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
					className: "text-sm text-muted-foreground mt-1",
					children: "Latest version shown. Open a bale for full version history and WhatsApp message."
				})] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
					asChild: true,
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Link, {
						to: "/bales/new",
						children: "Process bale"
					})
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "flex items-center gap-2",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
					value: status,
					onChange: (e) => setStatus(e.target.value),
					className: "max-w-xs",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: "",
							children: "All statuses"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: "hold",
							children: "Hold"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: "approved",
							children: "Approved"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: "released",
							children: "Released"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: "rejected",
							children: "Rejected"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: "submitted",
							children: "Submitted"
						})
					]
				})
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-2",
				children: [rows.map((b) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Link, {
					to: "/bales/$id",
					params: { id: String(b.id) },
					children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Card, {
						className: "hover:bg-accent/30 transition-colors mb-2",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
							className: "p-4 flex flex-col sm:flex-row sm:items-center justify-between gap-3",
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "min-w-0 space-y-1",
								children: [
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
										className: "font-medium",
										children: [
											"Bale #",
											b.baleNumber,
											" · ",
											b.itemCode,
											b.description ? ` – ${b.description}` : ""
										]
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
										className: "text-xs text-muted-foreground flex flex-wrap gap-x-3 gap-y-1",
										children: [
											/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: b.branch }),
											/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: b.processDate }),
											/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: ["Inv ", b.invoiceNumber] }),
											/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: ["v", b.currentVersion] }),
											b.isQualityException && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
												className: "text-warning",
												children: "Quality exception"
											})
										]
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
										className: "flex flex-wrap gap-2 pt-1",
										children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: b.status }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(DecisionBadge, { decision: b.decision })]
									})
								]
							}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "text-right space-y-1 shrink-0",
								children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(GpBadge, { gpPct: b.gpPct }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
									className: "text-xs text-muted-foreground tabular",
									children: [
										"Sales ",
										formatKina(b.totalSales),
										"costTotal" in b && b.costTotal != null ? ` · Cost ${formatKina(b.costTotal)}` : ""
									]
								})]
							})]
						})
					})
				}, b.id)), rows.length === 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
					className: "text-sm text-muted-foreground",
					children: "No bales match this filter."
				})]
			})
		]
	});
}
//#endregion
export { BalesPage as component };
