import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { t as cva } from "../_libs/class-variance-authority+clsx.mjs";
import { s as cn } from "./card-BCChUMM2.mjs";
import { r as DECISION_LABELS } from "./types-CGTOEDmO.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/status-badge-hGVH9_8P.js
var import_jsx_runtime = require_jsx_runtime();
var badgeVariants = cva("inline-flex items-center rounded-md border px-2 py-0.5 text-xs font-medium transition-colors", {
	variants: { variant: {
		default: "border-border bg-secondary text-secondary-foreground",
		success: "border-success/30 bg-success/10 text-success",
		warning: "border-warning/30 bg-warning/10 text-warning",
		danger: "border-danger/30 bg-danger/10 text-danger",
		info: "border-info/30 bg-info/10 text-info",
		outline: "border-border text-muted-foreground"
	} },
	defaultVariants: { variant: "default" }
});
function Badge({ className, variant, ...props }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		className: cn(badgeVariants({ variant }), className),
		...props
	});
}
function StatusBadge({ status }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Badge, {
		variant: {
			submitted: "info",
			hold: "warning",
			approved: "success",
			released: "success",
			rejected: "danger"
		}[status] ?? "default",
		children: status.toUpperCase()
	});
}
function DecisionBadge({ decision }) {
	if (!decision) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Badge, {
		variant: "outline",
		children: "—"
	});
	const d = decision;
	const label = DECISION_LABELS[d] ?? decision;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Badge, {
		variant: d === "RELEASE_APPROVED" ? "success" : d === "RELEASE_APPROVED_WITH_CONTROL" ? "info" : d === "REJECT_DO_NOT_RELEASE" ? "danger" : "warning",
		children: label
	});
}
function GpBadge({ gpPct }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Badge, {
		variant: gpPct >= 30 ? "success" : gpPct >= 25 ? "info" : gpPct >= 20 ? "warning" : "danger",
		children: [gpPct.toFixed(2), "%"]
	});
}
//#endregion
export { GpBadge as n, StatusBadge as r, DecisionBadge as t };
