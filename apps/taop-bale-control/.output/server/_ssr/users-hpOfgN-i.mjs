import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { A as updateProfileBranch, a as CardTitle, i as CardHeader, j as updateProfileRole, n as CardContent, r as CardDescription, t as Card, w as listProfiles } from "./card-BCChUMM2.mjs";
import { c as ROLE_LABELS, s as ROLES, t as BRANCHES } from "./types-CGTOEDmO.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DTA9wwqi.mjs";
import { t as Select } from "./select-Qnm5WtK3.mjs";
import { n as toast } from "../_libs/sonner.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/users-hpOfgN-i.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function UsersPage() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(UsersBody, {}) }) });
}
function UsersBody() {
	const [rows, setRows] = (0, import_react.useState)([]);
	const [err, setErr] = (0, import_react.useState)(null);
	function reload() {
		listProfiles().then(setRows).catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
	}
	(0, import_react.useEffect)(() => {
		reload();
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
				children: "Users & permissions"
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "text-sm text-muted-foreground mt-1",
				children: "Pricing clerks cannot see cost. Managers approve release. Accounts maintain invoices."
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Profiles" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Role controls cost visibility and workflow actions. Shop controls whose name appears in the Pricer list when a bale is processed there — leave it on \"All shops\" for staff who cover more than one." })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "space-y-3",
				children: [rows.map((u) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "flex flex-col sm:flex-row sm:items-center justify-between gap-3 rounded-lg border border-border p-3",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "font-medium text-sm",
						children: u.displayName
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
						className: "text-xs text-muted-foreground",
						children: u.email
					})] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "flex items-center gap-2",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Select, {
							value: u.role,
							onChange: async (e) => {
								try {
									await updateProfileRole({ data: {
										userId: u.userId,
										role: e.target.value
									} });
									toast.success("Role updated");
									reload();
								} catch (err) {
									toast.error(err instanceof Error ? err.message : "Failed");
								}
							},
							className: "w-44",
							children: ROLES.map((r) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
								value: r,
								children: ROLE_LABELS[r]
							}, r))
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
							value: u.branch ?? "",
							onChange: async (e) => {
								try {
									await updateProfileBranch({ data: {
										userId: u.userId,
										branch: e.target.value || null
									} });
									toast.success("Shop updated");
									reload();
								} catch (err) {
									toast.error(err instanceof Error ? err.message : "Failed");
								}
							},
							className: "w-52",
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
								value: "",
								children: "All shops"
							}), BRANCHES.map((b) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
								value: b,
								children: b
							}, b))]
						})]
					})]
				}, u.userId)), rows.length === 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
					className: "text-sm text-muted-foreground",
					children: "No profiles yet. Sign in to seed demo users."
				})]
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Access matrix" }) }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "text-sm space-y-2 text-muted-foreground",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", {
						className: "text-foreground",
						children: "Pricing Clerk"
					}), " — enter grades/values; no cost"] }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", {
						className: "text-foreground",
						children: "Supervisor"
					}), " — recheck grading/pricing; submit corrections"] }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", {
						className: "text-foreground",
						children: "Manager"
					}), " — approve release, bait bale, exceptions"] }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", {
						className: "text-foreground",
						children: "Accounts"
					}), " — invoices, costs, supplier balances"] }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", {
						className: "text-foreground",
						children: "Procurement"
					}), " — view costs for order planning"] }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("strong", {
						className: "text-foreground",
						children: "Administrator"
					}), " — users, rules, master data"] })
				]
			})] })
		]
	});
}
//#endregion
export { UsersPage as component };
