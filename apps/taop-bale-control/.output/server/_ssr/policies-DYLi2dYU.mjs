import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { M as upsertPolicy, S as listPolicies, a as CardTitle, i as CardHeader, n as CardContent, o as Button, r as CardDescription, t as Card } from "./card-BCChUMM2.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DTA9wwqi.mjs";
import { n as Label, t as Input } from "./label-2D5FOXir.mjs";
import { n as toast } from "../_libs/sonner.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/policies-DYLi2dYU.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function PoliciesPage() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(PoliciesBody, {}) }) });
}
function PoliciesBody() {
	const [data, setData] = (0, import_react.useState)(null);
	const [name, setName] = (0, import_react.useState)("");
	const [shipmentRef, setShipmentRef] = (0, import_react.useState)("");
	const [itemCode, setItemCode] = (0, import_react.useState)("");
	const [strongMin, setStrongMin] = (0, import_react.useState)("30");
	const [approvedMin, setApprovedMin] = (0, import_react.useState)("25");
	const [reviewMin, setReviewMin] = (0, import_react.useState)("20");
	const [specialMin, setSpecialMin] = (0, import_react.useState)("");
	const [saving, setSaving] = (0, import_react.useState)(false);
	function reload() {
		listPolicies().then(setData).catch((e) => toast.error(e instanceof Error ? e.message : "Failed"));
	}
	(0, import_react.useEffect)(() => {
		reload();
	}, []);
	async function onCreate(e) {
		e.preventDefault();
		setSaving(true);
		try {
			await upsertPolicy({ data: {
				name,
				shipmentRef: shipmentRef || void 0,
				itemCode: itemCode || void 0,
				strongMin: Number(strongMin),
				approvedMin: Number(approvedMin),
				reviewMin: Number(reviewMin),
				specialMin: specialMin ? Number(specialMin) : null,
				active: true
			} });
			toast.success("Policy saved");
			setName("");
			setShipmentRef("");
			setItemCode("");
			setSpecialMin("");
			reload();
		} catch (err) {
			toast.error(err instanceof Error ? err.message : "Failed");
		} finally {
			setSaving(false);
		}
	}
	if (!data) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-muted-foreground animate-pulse",
		children: "Loading policies…"
	});
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "space-y-6",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", {
				className: "text-xl font-semibold tracking-tight",
				children: "GP policies"
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "text-sm text-muted-foreground mt-1",
				children: "Configurable release thresholds. Specific shipment rules override the default."
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "space-y-2",
				children: data.policies.map((p) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, {
					className: "pb-2",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, {
						className: "text-base",
						children: p.name
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardDescription, { children: [
						p.shipmentRef ? `Shipment ${p.shipmentRef}` : "All shipments",
						p.itemCode ? ` · Item ${p.itemCode}` : " · All items",
						!p.active && " · inactive"
					] })]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
					className: "text-sm grid grid-cols-2 sm:grid-cols-4 gap-2",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Pill, {
							label: "Strong ≥",
							value: `${p.strongMin}%`
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Pill, {
							label: "Approved ≥",
							value: `${p.approvedMin}%`
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Pill, {
							label: "Review ≥",
							value: `${p.reviewMin}%`
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Pill, {
							label: "Special min",
							value: p.specialMin != null ? `${p.specialMin}%` : "—"
						})
					]
				})] }, p.id))
			}),
			data.canManage && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Add policy" }) }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("form", {
				onSubmit: onCreate,
				className: "grid sm:grid-cols-2 gap-3",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5 sm:col-span-2",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Name" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: name,
							onChange: (e) => setName(e.target.value),
							required: true
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Shipment ref (optional)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: shipmentRef,
							onChange: (e) => setShipmentRef(e.target.value)
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Item code (optional)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: itemCode,
							onChange: (e) => setItemCode(e.target.value)
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Strong min %" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							value: strongMin,
							onChange: (e) => setStrongMin(e.target.value)
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Approved min %" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							value: approvedMin,
							onChange: (e) => setApprovedMin(e.target.value)
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Review min %" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							value: reviewMin,
							onChange: (e) => setReviewMin(e.target.value)
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Special min % (optional)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							value: specialMin,
							onChange: (e) => setSpecialMin(e.target.value)
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "sm:col-span-2",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
							type: "submit",
							disabled: saving,
							children: saving ? "Saving…" : "Create policy"
						})
					})
				]
			}) })] })
		]
	});
}
function Pill({ label, value }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "rounded-md bg-muted/40 px-2.5 py-2",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
			className: "text-xs text-muted-foreground",
			children: label
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
			className: "font-medium tabular",
			children: value
		})]
	});
}
//#endregion
export { PoliciesPage as component };
