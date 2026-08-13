import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { c as HeadContent, d as createRouter, f as Outlet, h as createRootRoute, m as createFileRoute, p as lazyRouteComponent, s as Scripts } from "../_libs/@tanstack/react-router+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { i as TriangleAlert } from "../_libs/lucide-react.mjs";
import { t as Route$13 } from "./bales._id-CsSPQeCv.mjs";
import { t as Toaster } from "../_libs/sonner.mjs";
import { t as Route$14 } from "./invoices._id-CDrhYtBI.mjs";
import { t as auth } from "./server-D7pvzazw.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/router-fw6l7wts.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
/**
* App-wide client provider mounted once near the root (in `src/routes/__root.tsx`):
*
*   <AuthProvider><Outlet /></AuthProvider>
*
* Better Auth's React client (`@/lib/auth/client`) needs NO context provider —
* its `useSession()` works standalone — so this is a passthrough today. It's
* kept as the single, stable mount point for any future client-side providers
* (e.g. a toast or theme provider) without churning the root shell.
*/
function AuthProvider({ children }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(import_jsx_runtime.Fragment, { children });
}
/**
* Top branding bar for deployed apps. Visibility is deploy-controlled via
* VITE_* env (inlined by Vite at build time). Defaults off.
*/
var BANNER_HEIGHT = "2.25rem";
var BANNER_HEIGHT_VAR = "--grok-banner-h";
function readEnv(key) {
	const fromVite = {
		"BASE_URL": "/",
		"DEV": false,
		"MODE": "production",
		"PROD": true,
		"SSR": true,
		"TSS_DEV_SERVER": "false",
		"TSS_DEV_SSR_STYLES_BASEPATH": "/",
		"TSS_DEV_SSR_STYLES_ENABLED": "true",
		"TSS_DISABLE_CSRF_MIDDLEWARE_WARNING": "false",
		"TSS_INLINE_CSS_ENABLED": "false",
		"TSS_ROUTER_BASEPATH": "",
		"TSS_SERVER_FN_BASE": "/_serverFn/"
	}[key];
	if (fromVite !== void 0 && fromVite !== "") return fromVite;
}
function envFlag(key, defaultValue) {
	const raw = readEnv(key);
	if (raw === void 0) return defaultValue;
	const v = raw.trim().toLowerCase();
	if (v === "true" || v === "1" || v === "yes") return true;
	if (v === "false" || v === "0" || v === "no") return false;
	return defaultValue;
}
function RemixIcon() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("svg", {
		width: "14",
		height: "14",
		viewBox: "0 0 14 14",
		fill: "none",
		xmlns: "http://www.w3.org/2000/svg",
		className: "block size-3.5 shrink-0",
		"aria-hidden": true,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("path", {
				d: "M2.85059 3.5C3.42171 3.49757 3.9879 3.74949 4.36816 4.17562C5.82851 5.79822 7.28852 7.42134 8.74886 9.04394C8.91014 9.22468 9.14982 9.3323 9.39201 9.33333C9.39445 9.33335 9.39697 9.33333 9.39941 9.33333C9.69335 9.33354 9.98729 9.34136 10.2812 9.35612L9.50423 8.5791L10.3291 7.75423L12.4915 9.91667L10.3291 12.0791L9.50423 11.2542L10.2812 10.4766C9.98728 10.4914 9.69336 10.4998 9.39941 10.5C9.39371 10.5 9.38802 10.5 9.38232 10.5C8.81697 10.4976 8.25832 10.2462 7.88184 9.82438C6.42149 8.20178 4.96148 6.57866 3.50114 4.95605C3.33823 4.77345 3.09529 4.66561 2.85059 4.66667H1.75V3.5H2.85059Z",
				fill: "#417CFF"
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("path", {
				d: "M5.53597 8.52612C5.14663 8.95882 4.75754 9.39174 4.36816 9.82438C3.9879 10.2505 3.42171 10.5024 2.85059 10.5H1.75V9.33333H2.85059C3.09529 9.33439 3.33823 9.22655 3.50114 9.04394C3.91804 8.58073 4.33469 8.11725 4.75155 7.65397L5.53597 8.52612Z",
				fill: "#417CFF"
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("path", {
				d: "M12.4915 4.08333L10.3291 6.24577L9.50423 5.4209L10.2801 4.64445C9.99185 4.65884 9.70361 4.66667 9.41536 4.66667H9.39941C9.15471 4.66561 8.91177 4.77346 8.74886 4.95605C8.33197 5.41926 7.91473 5.88219 7.49788 6.34546L6.71346 5.47331C7.10279 5.04063 7.49247 4.60825 7.88184 4.17562C8.2621 3.74949 8.8283 3.49757 9.39941 3.5H9.41536C9.7036 3.5 9.99186 3.50726 10.2801 3.52165L9.50423 2.74577L10.3291 1.9209L12.4915 4.08333Z",
				fill: "#417CFF"
			})
		]
	});
}
function CreatedWithGrokBanner() {
	const showBanner = envFlag("VITE_SHOW_BUILT_WITH_GROK", false);
	(0, import_react.useLayoutEffect)(() => {
		if (!showBanner || typeof document === "undefined") return;
		const root = document.documentElement;
		root.style.setProperty(BANNER_HEIGHT_VAR, BANNER_HEIGHT);
		return () => {
			root.style.removeProperty(BANNER_HEIGHT_VAR);
		};
	}, [showBanner]);
	if (!showBanner) return null;
	const projectId = (readEnv("VITE_PROJECT_ID") ?? "").trim();
	const showRemix = envFlag("VITE_ALLOW_FORKING", false) && projectId.length > 0;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(import_jsx_runtime.Fragment, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		className: "h-9 w-full shrink-0",
		"aria-hidden": true
	}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "fixed top-0 left-0 right-0 z-[100] flex h-9 w-full items-center justify-center gap-4 bg-black px-3 text-[13px] leading-none text-white/90",
		"data-created-with-grok-banner": true,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("a", {
				href: "https://grok.com?m=build",
				target: "_blank",
				rel: "noopener noreferrer",
				className: "absolute inset-0",
				"aria-label": "Created with Grok"
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
				className: "relative z-10 pointer-events-none select-none font-medium tracking-tight text-white/80",
				children: "Created with Grok"
			}),
			showRemix ? /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("a", {
				href: `https://grok.com/remix?app_id=${encodeURIComponent(projectId)}`,
				target: "_blank",
				rel: "noopener noreferrer",
				className: "relative z-10 inline-flex h-6 items-center gap-1.5 rounded-full border border-white/10 bg-white/10 px-2.5 text-[12px] font-medium text-white transition-colors hover:bg-white/15",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(RemixIcon, {}), "Remix"]
			}) : null
		]
	})] });
}
function AppErrorComponent({ error }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("main", {
		className: "flex min-h-screen flex-col items-center justify-center gap-3 px-6 text-center bg-zinc-50 text-zinc-900 dark:bg-zinc-950 dark:text-zinc-50",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
				className: "text-red-500",
				"aria-hidden": "true",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(TriangleAlert, {
					className: "size-10",
					strokeWidth: 2
				})
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", {
				className: "text-lg font-semibold",
				children: "Something went wrong"
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "max-w-md text-sm break-words text-zinc-500 dark:text-zinc-400",
				children: error.message || "An unexpected error occurred. Try reloading the page."
			})
		]
	});
}
var styles_default = "/assets/styles-BlGHsgV5.css";
var Route$12 = createRootRoute({
	head: () => ({
		meta: [
			{ charSet: "utf-8" },
			{
				name: "viewport",
				content: "width=device-width, initial-scale=1, viewport-fit=cover"
			},
			{ title: "TAOP Bale Control" },
			{
				name: "description",
				content: "TAOP Bale Control — invoice-linked cost, GP governance, release approval"
			},
			{
				name: "theme-color",
				content: "#0c0e12"
			},
			{
				name: "apple-mobile-web-app-capable",
				content: "yes"
			}
		],
		links: [{
			rel: "stylesheet",
			href: styles_default
		}, {
			rel: "manifest",
			href: "/manifest.webmanifest"
		}]
	}),
	errorComponent: AppErrorComponent,
	component: RootComponent
});
function RootComponent() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(RootDocument, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(AuthProvider, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Outlet, {}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Toaster, {
		theme: "dark",
		position: "top-center",
		richColors: true,
		closeButton: true
	})] }) });
}
function RootDocument({ children }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("html", {
		lang: "en",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("head", { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(HeadContent, {}) }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("body", { children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CreatedWithGrokBanner, {}),
			children,
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Scripts, {})
		] })]
	});
}
var $$splitComponentImporter$10 = () => import("./routes-DRc0ixLz.mjs");
var Route$11 = createFileRoute("/")({ component: lazyRouteComponent($$splitComponentImporter$10, "component") });
var $$splitComponentImporter$9 = () => import("./approvals-BQCrGKh8.mjs");
var Route$10 = createFileRoute("/approvals")({ component: lazyRouteComponent($$splitComponentImporter$9, "component") });
var $$splitComponentImporter$8 = () => import("./audit-BSR4MKt6.mjs");
var Route$9 = createFileRoute("/audit")({ component: lazyRouteComponent($$splitComponentImporter$8, "component") });
var $$splitComponentImporter$7 = () => import("./bales-BZHHDHlT.mjs");
var Route$8 = createFileRoute("/bales")({ component: lazyRouteComponent($$splitComponentImporter$7, "component") });
var $$splitComponentImporter$6 = () => import("./invoices-LB_9scZI.mjs");
var Route$7 = createFileRoute("/invoices")({ component: lazyRouteComponent($$splitComponentImporter$6, "component") });
var $$splitComponentImporter$5 = () => import("./login-agLF7XMC.mjs");
var Route$6 = createFileRoute("/login")({ component: lazyRouteComponent($$splitComponentImporter$5, "component") });
var $$splitComponentImporter$4 = () => import("./policies-DYLi2dYU.mjs");
var Route$5 = createFileRoute("/policies")({ component: lazyRouteComponent($$splitComponentImporter$4, "component") });
var $$splitComponentImporter$3 = () => import("./stock-5VHYwgmL.mjs");
var Route$4 = createFileRoute("/stock")({ component: lazyRouteComponent($$splitComponentImporter$3, "component") });
var $$splitComponentImporter$2 = () => import("./users-hpOfgN-i.mjs");
var Route$3 = createFileRoute("/users")({ component: lazyRouteComponent($$splitComponentImporter$2, "component") });
var $$splitComponentImporter$1 = () => import("./bales.new-CPv8LFw3.mjs");
var Route$2 = createFileRoute("/bales/new")({ component: lazyRouteComponent($$splitComponentImporter$1, "component") });
var $$splitComponentImporter = () => import("./invoices.new-Ie28SB8J.mjs");
var Route$1 = createFileRoute("/invoices/new")({ component: lazyRouteComponent($$splitComponentImporter, "component") });
/**
* Shows what the entered per-kg rate actually costs for one bale. This is the
* guard against the per-bale/per-kg mix-up: entering a whole-bale price makes
* this figure explode by the bale weight, which is impossible to miss.
*/
/**
* Proves the invoice was captured completely: the line totals you typed from
* the supplier's document must add up to the document total. A mismatch means
* a line was missed or mistyped, which is far easier to catch here than after
* bales have been priced against it.
*/
var Route = createFileRoute("/api/auth/$")({ server: { handlers: {
	GET: ({ request }) => auth.handler(request),
	POST: ({ request }) => auth.handler(request)
} } });
var IndexRoute = Route$11.update({
	id: "/",
	path: "/",
	getParentRoute: () => Route$12
});
var ApprovalsRoute = Route$10.update({
	id: "/approvals",
	path: "/approvals",
	getParentRoute: () => Route$12
});
var AuditRoute = Route$9.update({
	id: "/audit",
	path: "/audit",
	getParentRoute: () => Route$12
});
var BalesRoute = Route$8.update({
	id: "/bales",
	path: "/bales",
	getParentRoute: () => Route$12
});
var InvoicesRoute = Route$7.update({
	id: "/invoices",
	path: "/invoices",
	getParentRoute: () => Route$12
});
var LoginRoute = Route$6.update({
	id: "/login",
	path: "/login",
	getParentRoute: () => Route$12
});
var PoliciesRoute = Route$5.update({
	id: "/policies",
	path: "/policies",
	getParentRoute: () => Route$12
});
var StockRoute = Route$4.update({
	id: "/stock",
	path: "/stock",
	getParentRoute: () => Route$12
});
var UsersRoute = Route$3.update({
	id: "/users",
	path: "/users",
	getParentRoute: () => Route$12
});
var BalesIdRoute = Route$13.update({
	id: "/$id",
	path: "/$id",
	getParentRoute: () => BalesRoute
});
var BalesNewRoute = Route$2.update({
	id: "/new",
	path: "/new",
	getParentRoute: () => BalesRoute
});
var InvoicesIdRoute = Route$14.update({
	id: "/$id",
	path: "/$id",
	getParentRoute: () => InvoicesRoute
});
var InvoicesNewRoute = Route$1.update({
	id: "/new",
	path: "/new",
	getParentRoute: () => InvoicesRoute
});
var ApiAuthSplatRoute = Route.update({
	id: "/api/auth/$",
	path: "/api/auth/$",
	getParentRoute: () => Route$12
});
var BalesRouteChildren = {
	BalesIdRoute,
	BalesNewRoute
};
var BalesRouteWithChildren = BalesRoute._addFileChildren(BalesRouteChildren);
var InvoicesRouteChildren = {
	InvoicesIdRoute,
	InvoicesNewRoute
};
var rootRouteChildren = {
	IndexRoute,
	ApprovalsRoute,
	AuditRoute,
	BalesRoute: BalesRouteWithChildren,
	InvoicesRoute: InvoicesRoute._addFileChildren(InvoicesRouteChildren),
	LoginRoute,
	PoliciesRoute,
	StockRoute,
	UsersRoute,
	ApiAuthSplatRoute
};
var routeTree = Route$12._addFileChildren(rootRouteChildren)._addFileTypes();
function getRouter() {
	return createRouter({
		routeTree,
		defaultErrorComponent: AppErrorComponent,
		scrollRestoration: true
	});
}
//#endregion
export { getRouter };
