import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { i as require_jsx_runtime, n as Slot } from "../_libs/@radix-ui/react-label+[...].mjs";
import { i as createServerFn, n as __exportAll, o as getServerFnById, t as TSS_SERVER_FUNCTION } from "./ssr.mjs";
import { t as authClient } from "./client-DoIlhwOD.mjs";
import { t as authMiddleware } from "./middleware-CBM2NVur.mjs";
import { n as clsx, t as cva } from "../_libs/class-variance-authority+clsx.mjs";
import { t as twMerge } from "../_libs/tailwind-merge.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/card-BCChUMM2.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
var createSsrRpc = (functionId) => {
	const url = "/_serverFn/" + functionId;
	const serverFnMeta = { id: functionId };
	const fn = async (...args) => {
		return (await getServerFnById(functionId, { origin: "server" }))(...args);
	};
	return Object.assign(fn, {
		url,
		serverFnMeta,
		[TSS_SERVER_FUNCTION]: true
	});
};
var server_exports = /* @__PURE__ */ __exportAll({
	approveBale: () => approveBale,
	bootstrapTaop: () => bootstrapTaop,
	createBale: () => createBale,
	createInvoice: () => createInvoice,
	createSupplier: () => createSupplier,
	getBale: () => getBale,
	getDashboard: () => getDashboard,
	getInvoice: () => getInvoice,
	getMyProfile: () => getMyProfile,
	listAudit: () => listAudit,
	listBales: () => listBales,
	listInvoices: () => listInvoices,
	listPolicies: () => listPolicies,
	listPricers: () => listPricers,
	listProfiles: () => listProfiles,
	listSuppliers: () => listSuppliers,
	previewGp: () => previewGp,
	releaseBale: () => releaseBale,
	submitRecheck: () => submitRecheck,
	updateProfileBranch: () => updateProfileBranch,
	updateProfileRole: () => updateProfileRole,
	upsertPolicy: () => upsertPolicy
});
/**
* Two-tier A Grade (SOP 26 July 2026): the reduced-price portion (colour-faded,
* old-fashion, oversized, slow-moving — e.g. K8 instead of K12) must be a
* subset of the A Grade totals. Items stay A Grade; they are never moved to B.
*/
var bootstrapTaop = createServerFn({ method: "POST" }).handler(createSsrRpc("63a96fe28646b8b047c6605988075d6a0751143357f857374f58b4db552ce2c3"));
var getMyProfile = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("dcae307be83f5ff81f280f37e2e31233a235b95f038dcbb2ba4ba5974aab0dd5"));
var listProfiles = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("f8987121515ae444e56957a10f8c54ddb5bcc13043661692b26190145d8ffa9d"));
/**
* Staff who may be named as the pricer on a bale, for the Process Bale
* dropdown. Unlike listProfiles this is readable by any signed-in user —
* a pricing clerk has to be able to pick a colleague's name — but it exposes
* only display names, never emails or roles.
*/
var listPricers = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d ?? {}).handler(createSsrRpc("6a7ba2fb28aa1c4e817344d35d66ff132d02ebd12a2d049494230e981b0102ba"));
var updateProfileBranch = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("a2da52706544b014b4e3f9119b65c69ba071e7d4c860da9d92592c1fb71a8573"));
var updateProfileRole = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("1341fb0ff1ada7b91ff7c2044be04c460b99acb1602031c9d2655a27fe648514"));
var getDashboard = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("b8f94091683e30ff43dc84118a74ba84e5623c8904a81d6273470baf5ed346d2"));
var listSuppliers = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("05aa39ac943c18a7577eaf1419157b2f511882ee0b4bb1ca9124f5178ff390b6"));
var createSupplier = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("ffa44e00618969e91bfac8747cb1d79236ea97e3c6a921516f9e597d27c1e105"));
var listInvoices = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("c882f7492958b702dd9a0f6f902ea5697545ae803359faf3542bc5be4706dc72"));
var getInvoice = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("acd7ef3669ce1005258a3665556f10887793fd9c62c6b7079d1870273327c4de"));
var createInvoice = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("ac6e3d597c1e505c4ef1059c77ea2e93b1611b3d8ebbd4c1174ae26dd28eae05"));
createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("4f2f1c1aee3c3338f5f6641b8f99debcb8515fdf08e6ad8d670572ce9d5887ed"));
var listBales = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d ?? {}).handler(createSsrRpc("51484c6b7984e6f53960ad70c684d33d3108e165a542e067ce781ca5c0206d55"));
var getBale = createServerFn({ method: "GET" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("e747db68ee2bc80b4029b5e4db0cc2bcf2f404802758c145c0601b05c0e91149"));
var createBale = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("a8f0526a04b5602a66159e02461221125b4b30cdd066763e958b75b8c8b1b136"));
var submitRecheck = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("0e55ce48a95ab2344dff1789a336f85910045e7ef71abe347c3948482449d417"));
var approveBale = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("3ac8cd802555b1b4b39299ddc077a8160031ac77fbe72b2884937ae3d73d50d9"));
var releaseBale = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("e4de3afd96de30ec583e7179102165fa6f9f482f5739cdfc800b051673d39574"));
var listPolicies = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("3c1cd37e7fdd57c2af1d609e35c928d80dc2a6c3160fd9d04579d9fa9bd1e6b4"));
var upsertPolicy = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("726d749f11bed01d14f11094587100ca5af92749f5740a920a7f776d4e9cd5ee"));
var listAudit = createServerFn({ method: "GET" }).middleware([authMiddleware]).handler(createSsrRpc("859536467a2b55a214a8afe669e37a5eb5b17e7f75a06c709dce2324c4ffd132"));
var previewGp = createServerFn({ method: "POST" }).middleware([authMiddleware]).validator((d) => d).handler(createSsrRpc("92bf1b37458eb5e439886b908f6466eba98e057638cdc53364901b38457873fd"));
/**
* Current user + loading state. Same behavior in live preview and when deployed:
*   - Auth enabled (default) -> the real signed-in user; `user` is `null` while
*                            the session resolves (`isPending: true`) and when
*                            signed out (`isPending: false`). Session comes from
*                            Better Auth `useSession()` → `/api/auth/get-session`
*                            (cookie when deployed; bearer in live preview).
*   - Auth disabled (`VITE_AUTH_ENABLED=false`) -> `DEV_USER`, never pending.
*
* Protect a route by waiting out `isPending` before acting on `user` —
* redirecting on `user: null` alone bounces signed-in visitors to sign-in on
* every hard reload:
*
*   import { RedirectToSignIn } from "@/lib/auth/gates";
*   const { user, isPending } = useCurrentUserState();
*   if (isPending) return null;              // still resolving — don't redirect yet
*   if (!user) return <RedirectToSignIn />;  // definitely signed out
*
* `authEnabled` is a module-level constant fixed at load, so the guarded hook
* call keeps a stable hook order across every render of a given component.
*/
function useCurrentUserState() {
	const { data, isPending } = authClient.useSession();
	const user = data?.user;
	return {
		user: user ? {
			id: user.id,
			displayName: user.name ?? null,
			primaryEmail: user.email ?? null,
			profileImageUrl: user.image ?? null,
			isDevFallback: false
		} : null,
		isPending
	};
}
/**
* Convenience view of `useCurrentUserState().user` for display (e.g.
* `user?.displayName ?? "Guest"`). NOTE: `null` means *loading OR signed out* —
* for redirects/guards use `useCurrentUserState()` and check `isPending`.
*/
function useCurrentUser() {
	return useCurrentUserState().user;
}
function cn(...inputs) {
	return twMerge(clsx(inputs));
}
var buttonVariants = cva("inline-flex items-center justify-center gap-2 whitespace-nowrap rounded-md text-sm font-medium transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring disabled:pointer-events-none disabled:opacity-50 min-h-11 px-4", {
	variants: {
		variant: {
			default: "bg-primary text-primary-foreground hover:bg-primary/90",
			secondary: "bg-secondary text-secondary-foreground hover:bg-secondary/80 border border-border",
			outline: "border border-border bg-transparent hover:bg-accent text-foreground",
			ghost: "hover:bg-accent text-foreground",
			danger: "bg-destructive/15 text-destructive border border-destructive/30 hover:bg-destructive/25",
			success: "bg-success/15 text-success border border-success/30 hover:bg-success/25"
		},
		size: {
			default: "h-11 px-4 py-2",
			sm: "h-9 rounded-md px-3 text-xs",
			lg: "h-12 rounded-lg px-6",
			icon: "h-11 w-11"
		}
	},
	defaultVariants: {
		variant: "default",
		size: "default"
	}
});
var Button = import_react.forwardRef(({ className, variant, size, asChild = false, ...props }, ref) => {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(asChild ? Slot : "button", {
		className: cn(buttonVariants({
			variant,
			size,
			className
		})),
		ref,
		...props
	});
});
Button.displayName = "Button";
function Card({ className, ...props }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		className: cn("rounded-xl border border-border bg-card text-card-foreground shadow-sm", className),
		...props
	});
}
function CardHeader({ className, ...props }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		className: cn("flex flex-col gap-1.5 p-5 pb-3", className),
		...props
	});
}
function CardTitle({ className, ...props }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("h3", {
		className: cn("text-base font-semibold tracking-tight", className),
		...props
	});
}
function CardDescription({ className, ...props }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: cn("text-sm text-muted-foreground", className),
		...props
	});
}
function CardContent({ className, ...props }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		className: cn("p-5 pt-2", className),
		...props
	});
}
//#endregion
export { updateProfileBranch as A, listPricers as C, releaseBale as D, previewGp as E, upsertPolicy as M, createSsrRpc as N, server_exports as O, listPolicies as S, listSuppliers as T, getInvoice as _, CardTitle as a, listBales as b, useCurrentUser as c, bootstrapTaop as d, createBale as f, getDashboard as g, getBale as h, CardHeader as i, updateProfileRole as j, submitRecheck as k, useCurrentUserState as l, createSupplier as m, CardContent as n, Button as o, createInvoice as p, CardDescription as r, cn as s, Card as t, approveBale as u, getMyProfile as v, listProfiles as w, listInvoices as x, listAudit as y };
