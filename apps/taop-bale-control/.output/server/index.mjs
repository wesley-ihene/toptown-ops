globalThis.__nitro_main__ = import.meta.url;
import { a as serve, i as NodeResponse } from "./_libs/h3-v2+rou3+srvx.mjs";
import { a as toEventHandler, i as defineLazyEventHandler, n as HTTPError, r as defineHandler, t as H3Core } from "./_libs/h3+rou3+srvx.mjs";
import { i as withoutTrailingSlash, n as joinURL, r as withLeadingSlash, t as decodePath } from "./_libs/ufo.mjs";
import { promises } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";
//#region #nitro-vite-setup
function lazyService(loader) {
	let promise, mod;
	return { fetch(req) {
		if (mod) return mod.fetch(req);
		if (!promise) promise = loader().then((_mod) => mod = _mod.default || _mod);
		return promise.then((mod) => mod.fetch(req));
	} };
}
var services = { ["ssr"]: lazyService(() => import("./_ssr/ssr.mjs").then((n) => n.s)) };
globalThis.__nitro_vite_envs__ = services;
//#endregion
//#region node_modules/nitro/dist/runtime/internal/route-rules.mjs
var headers = ((m) => function headersRouteRule(event) {
	for (const [key, value] of Object.entries(m.options || {})) event.res.headers.set(key, value);
});
//#endregion
//#region #nitro/virtual/public-assets-data
var public_assets_data_default = {
	"/favicon.svg": {
		"type": "image/svg+xml",
		"etag": "\"13a-M457k/4hH9BveCTmx+XMIeUZ9I8\"",
		"mtime": "2026-08-18T04:34:11.697Z",
		"size": 314,
		"path": "../public/favicon.svg"
	},
	"/manifest.webmanifest": {
		"type": "application/manifest+json",
		"etag": "\"19b-XKr+AuNwtcUkVPpk93Uvxhs5Eok\"",
		"mtime": "2026-08-18T04:34:11.701Z",
		"size": 411,
		"path": "../public/manifest.webmanifest"
	},
	"/assets/approvals-CKtBrzwA.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"95c-hQ5agp8KZZ8EmG+4sk3jCniBM5o\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 2396,
		"path": "../public/assets/approvals-CKtBrzwA.js"
	},
	"/assets/auth-gate-CSSjt7o1.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"27d3-SdohM27xWBljrVfkvXgS9qITCSU\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 10195,
		"path": "../public/assets/auth-gate-CSSjt7o1.js"
	},
	"/assets/audit-BfhvZy7P.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"743-n60ZLf1uim2Q2wZZcnY9WxGLRL4\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 1859,
		"path": "../public/assets/audit-BfhvZy7P.js"
	},
	"/assets/bales-D8qQiP3h.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"d43-0223WF1kdvOv1ujLv6O277X7Orw\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 3395,
		"path": "../public/assets/bales-D8qQiP3h.js"
	},
	"/assets/bales._id-z70l1OTc.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"390c-G7hSOra0xJRPJzOd9VKPJcRKBi0\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 14604,
		"path": "../public/assets/bales._id-z70l1OTc.js"
	},
	"/assets/bales.new-D7sBmQUV.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"24c2-ZlxeevOxSZ7SM6EAfyNQXmjK94k\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 9410,
		"path": "../public/assets/bales.new-D7sBmQUV.js"
	},
	"/assets/card-DsD2aCV4.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"8047-TwjqLABZnpz/T/iZCVRSW40qOak\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 32839,
		"path": "../public/assets/card-DsD2aCV4.js"
	},
	"/assets/client-ClpLjI3k.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"7394-RmigpiN1OJTVbe81SKLFIQD248w\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 29588,
		"path": "../public/assets/client-ClpLjI3k.js"
	},
	"/assets/gp-o1NrU5aV.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"75-AQIIfG6UEn3NJDjBhyHmSW1aogU\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 117,
		"path": "../public/assets/gp-o1NrU5aV.js"
	},
	"/assets/createLucideIcon-DZlpvFGC.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"5f57-SFdI2rLglx64n1MfZGHig3mskTo\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 24407,
		"path": "../public/assets/createLucideIcon-DZlpvFGC.js"
	},
	"/assets/invoices-1WTtLGeN.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"ae6-ARmBqxBqKHJTAC5rq0ssmUDg/iU\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 2790,
		"path": "../public/assets/invoices-1WTtLGeN.js"
	},
	"/assets/invoices._id-CYEtWvzJ.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"f6a-i3L2+JIAVGVNOvX6o/ugxs1Or3Y\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 3946,
		"path": "../public/assets/invoices._id-CYEtWvzJ.js"
	},
	"/assets/invoices.new-Cs3yIxUP.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"3783-7i9hA6U+nAfCmwgQjrblxQh5Hd0\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 14211,
		"path": "../public/assets/invoices.new-Cs3yIxUP.js"
	},
	"/assets/label-DUfbLULo.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"608-a1HkgVlk29ZyrFol7k/PvD4QY0c\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 1544,
		"path": "../public/assets/label-DUfbLULo.js"
	},
	"/assets/lazyRouteComponent-BTmRjszi.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"fc8-KVZXwmQ7TKbdG7U7k2/OW9uNwhg\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 4040,
		"path": "../public/assets/lazyRouteComponent-BTmRjszi.js"
	},
	"/assets/login-1kPEMC9E.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"a5e-Hwfpewu7ZjEpU8eSJm+VK6/up5o\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 2654,
		"path": "../public/assets/login-1kPEMC9E.js"
	},
	"/assets/index-B_mWgMmR.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"45702-h1wkU/kZfuPRbPk5NW0ZdsHnibY\"",
		"mtime": "2026-08-18T04:34:07.982Z",
		"size": 284418,
		"path": "../public/assets/index-B_mWgMmR.js"
	},
	"/assets/page-help-89bCGyNd.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"1649-WsYNcajWbxUX0XPRw0wlYSBnrw0\"",
		"mtime": "2026-08-18T04:34:07.986Z",
		"size": 5705,
		"path": "../public/assets/page-help-89bCGyNd.js"
	},
	"/assets/policies-Cf4N0dta.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"fcf-XEoIgx7IIT/fTOhWT+3nQ5YEwco\"",
		"mtime": "2026-08-18T04:34:07.990Z",
		"size": 4047,
		"path": "../public/assets/policies-Cf4N0dta.js"
	},
	"/assets/preload-helper-Clb2wZ58.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"8a03-Lt7Hkz4zklKGZ0gU2LpyV9DYqxw\"",
		"mtime": "2026-08-18T04:34:07.990Z",
		"size": 35331,
		"path": "../public/assets/preload-helper-Clb2wZ58.js"
	},
	"/assets/react-SIfiwpqq.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"1ff9-FGVdof4/lFGmrdRsB9EIvuwBlYc\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 8185,
		"path": "../public/assets/react-SIfiwpqq.js"
	},
	"/assets/root-DLTE-HSj.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"20-vSYConOtSP6ciwr9zKsPixNwWmc\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 32,
		"path": "../public/assets/root-DLTE-HSj.js"
	},
	"/assets/routes-C7YmClVZ.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"5afa8-FoZLAZVjVlcDvv77Ts9uLOej7dA\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 372648,
		"path": "../public/assets/routes-C7YmClVZ.js"
	},
	"/assets/select-lKWmHL4C.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"200-irYArvPvPb5tzZ1yENOUmtsEOlY\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 512,
		"path": "../public/assets/select-lKWmHL4C.js"
	},
	"/assets/server-ABl5u3oN.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"20b1-0Pa+61LWNN7i8p48FVlHzc+nIeU\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 8369,
		"path": "../public/assets/server-ABl5u3oN.js"
	},
	"/assets/status-badge-8X-mfR4n.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"531-1A98zYfK/dYq7TFnsXhVnfaTEaQ\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 1329,
		"path": "../public/assets/status-badge-8X-mfR4n.js"
	},
	"/assets/stock-DzGVsZcQ.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"370e-JkGocuz3t8dnGDeQDBY5gADydsg\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 14094,
		"path": "../public/assets/stock-DzGVsZcQ.js"
	},
	"/assets/stock-PiuOXrNk.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"533-OHr32Ei2ml+BRBfHyeU19eqlARY\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 1331,
		"path": "../public/assets/stock-PiuOXrNk.js"
	},
	"/assets/styles.css": {
		"type": "text/css; charset=utf-8",
		"etag": "\"a0d4-KB19+HGEenGoetk6KDXO9I1A/rQ\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 41172,
		"path": "../public/assets/styles.css"
	},
	"/assets/textarea-0sAP_Pic.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"214-E62kBo1C8siZ8JMarUpdS15RWqA\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 532,
		"path": "../public/assets/textarea-0sAP_Pic.js"
	},
	"/assets/useNavigate--9J_8Hoq.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"12a1-P2LVzzSXnkoRz+gWuyY/y/e9+Lo\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 4769,
		"path": "../public/assets/useNavigate--9J_8Hoq.js"
	},
	"/assets/users-BNzi0lxm.js": {
		"type": "text/javascript; charset=utf-8",
		"etag": "\"e1a-G4XzKlUg7T4PXwqwlmt5caWc4Iw\"",
		"mtime": "2026-08-18T04:34:07.998Z",
		"size": 3610,
		"path": "../public/assets/users-BNzi0lxm.js"
	}
};
//#endregion
//#region #nitro/virtual/public-assets-node
function readAsset(id) {
	const serverDir = dirname(fileURLToPath(globalThis.__nitro_main__));
	return promises.readFile(resolve(serverDir, public_assets_data_default[id].path));
}
//#endregion
//#region #nitro/virtual/public-assets
var publicAssetBases = {};
function isPublicAssetURL(id = "") {
	if (public_assets_data_default[id]) return true;
	for (const base in publicAssetBases) if (id.startsWith(base)) return true;
	return false;
}
function getAsset(id) {
	return public_assets_data_default[id];
}
//#endregion
//#region node_modules/nitro/dist/runtime/internal/static.mjs
var METHODS = /* @__PURE__ */ new Set(["HEAD", "GET"]);
var EncodingMap = {
	gzip: ".gz",
	br: ".br",
	zstd: ".zst"
};
var static_default = defineHandler((event) => {
	if (event.req.method && !METHODS.has(event.req.method)) return;
	let id = decodePath(withLeadingSlash(withoutTrailingSlash(event.url.pathname)));
	let asset;
	const encodings = [...(event.req.headers.get("accept-encoding") || "").split(",").map((e) => EncodingMap[e.trim()]).filter(Boolean).sort(), ""];
	for (const encoding of encodings) for (const _id of [id + encoding, joinURL(id, "index.html" + encoding)]) {
		const _asset = getAsset(_id);
		if (_asset) {
			asset = _asset;
			id = _id;
			break;
		}
	}
	if (!asset) {
		if (isPublicAssetURL(id)) {
			event.res.headers.delete("Cache-Control");
			throw new HTTPError({ status: 404 });
		}
		return;
	}
	if (encodings.length > 1) event.res.headers.append("Vary", "Accept-Encoding");
	if (event.req.headers.get("if-none-match") === asset.etag) {
		event.res.status = 304;
		event.res.statusText = "Not Modified";
		return "";
	}
	const ifModifiedSinceH = event.req.headers.get("if-modified-since");
	const mtimeDate = new Date(asset.mtime);
	if (ifModifiedSinceH && asset.mtime && new Date(ifModifiedSinceH) >= mtimeDate) {
		event.res.status = 304;
		event.res.statusText = "Not Modified";
		return "";
	}
	if (asset.type) event.res.headers.set("Content-Type", asset.type);
	if (asset.etag && !event.res.headers.has("ETag")) event.res.headers.set("ETag", asset.etag);
	if (asset.mtime && !event.res.headers.has("Last-Modified")) event.res.headers.set("Last-Modified", mtimeDate.toUTCString());
	if (asset.encoding && !event.res.headers.has("Content-Encoding")) event.res.headers.set("Content-Encoding", asset.encoding);
	if (asset.size > 0 && !event.res.headers.has("Content-Length")) event.res.headers.set("Content-Length", asset.size.toString());
	return readAsset(id);
});
//#endregion
//#region #nitro/virtual/routing
var findRouteRules = /* @__PURE__ */ (() => {
	const $0 = [{
		name: "headers",
		route: "/assets/**",
		handler: headers,
		options: { "cache-control": "public, max-age=31536000, immutable" }
	}];
	return (m, p) => {
		let r = [];
		if (p.charCodeAt(p.length - 1) === 47) p = p.slice(0, -1) || "/";
		let s = p.split("/");
		if (s.length > 1) {
			if (s[1] === "assets") r.unshift({
				data: $0,
				params: { "_": s.slice(2).join("/") }
			});
		}
		return r;
	};
})();
var _lazy_XVi95u = defineLazyEventHandler(() => import("./_chunks/ssr-renderer.mjs"));
var findRoute = /* @__PURE__ */ (() => {
	const data = {
		route: "/**",
		handler: _lazy_XVi95u
	};
	return ((_m, p) => {
		return {
			data,
			params: { "_": p.slice(1) }
		};
	});
})();
var globalMiddleware = [toEventHandler(static_default)].filter(Boolean);
//#endregion
//#region node_modules/nitro/dist/runtime/internal/error/prod.mjs
var errorHandler = (error, event) => {
	const res = defaultHandler(error, event);
	return new NodeResponse(typeof res.body === "string" ? res.body : JSON.stringify(res.body, null, 2), res);
};
function defaultHandler(error, event) {
	const unhandled = error.unhandled ?? !HTTPError.isError(error);
	const { status = 500, statusText = "" } = unhandled ? {} : error;
	if (status === 404) {
		const url = event.url || new URL(event.req.url);
		const baseURL = "/";
		if (/^\/[^/]/.test(baseURL) && !url.pathname.startsWith(baseURL)) return {
			status: 302,
			headers: new Headers({ location: `${baseURL}${url.pathname.slice(1)}${url.search}` })
		};
	}
	const headers = new Headers(unhandled ? {} : error.headers);
	headers.set("content-type", "application/json; charset=utf-8");
	return {
		status,
		statusText,
		headers,
		body: {
			error: true,
			...unhandled ? {
				status,
				unhandled: true
			} : typeof error.toJSON === "function" ? error.toJSON() : {
				status,
				statusText,
				message: error.message
			}
		}
	};
}
//#endregion
//#region #nitro/virtual/error-handler
var errorHandlers = [errorHandler];
async function error_handler_default(error, event) {
	for (const handler of errorHandlers) try {
		const response = await handler(error, event, { defaultHandler });
		if (response) return response;
	} catch (error) {
		console.error(error);
	}
}
//#endregion
//#region #nitro/virtual/app
function createNitroApp() {
	const captureError = (error, errorCtx) => {
		if (errorCtx?.event) {
			const errors = errorCtx.event.req.context?.nitro?.errors;
			if (errors) errors.push({
				error,
				context: errorCtx
			});
		}
	};
	const h3App = createH3App({ onError(error, event) {
		return error_handler_default(error, event);
	} });
	let appHandler = (req) => {
		req.context ||= {};
		req.context.nitro = req.context.nitro || { errors: [] };
		return h3App.fetch(req);
	};
	return {
		fetch: appHandler,
		h3: h3App,
		hooks: void 0,
		captureError
	};
}
function createH3App(config) {
	const h3App = new H3Core(config);
	h3App["~findRoute"] = (event) => findRoute(event.req.method, event.url.pathname);
	h3App["~middleware"].push(...globalMiddleware);
	h3App["~getMiddleware"] = (event, route) => {
		const pathname = event.url.pathname;
		const method = event.req.method;
		const middleware = [];
		const routeRules = getRouteRules(method, pathname);
		event.context.routeRules = routeRules?.routeRules;
		if (routeRules?.routeRuleMiddleware.length) middleware.push(...routeRules.routeRuleMiddleware);
		middleware.push(...h3App["~middleware"]);
		if (route?.data?.middleware?.length) middleware.push(...route.data.middleware);
		return middleware;
	};
	return h3App;
}
//#endregion
//#region node_modules/nitro/dist/runtime/internal/app.mjs
var APP_ID = "default";
function useNitroApp() {
	let instance = useNitroApp._instance;
	if (instance) return instance;
	instance = useNitroApp._instance = createNitroApp();
	globalThis.__nitro__ = globalThis.__nitro__ || {};
	globalThis.__nitro__[APP_ID] = instance;
	return instance;
}
function getRouteRules(method, pathname) {
	const m = findRouteRules(method, pathname);
	if (!m?.length) return { routeRuleMiddleware: [] };
	const routeRules = {};
	for (const layer of m) for (const rule of layer.data) {
		const currentRule = routeRules[rule.name];
		if (currentRule) {
			if (rule.options === false) {
				delete routeRules[rule.name];
				continue;
			}
			if (typeof currentRule.options === "object" && typeof rule.options === "object") currentRule.options = {
				...currentRule.options,
				...rule.options
			};
			else currentRule.options = rule.options;
			currentRule.route = rule.route;
			currentRule.params = {
				...currentRule.params,
				...layer.params
			};
		} else if (rule.options !== false) routeRules[rule.name] = {
			...rule,
			params: layer.params
		};
	}
	const middleware = [];
	const orderedRules = Object.values(routeRules).sort((a, b) => (a.handler?.order || 0) - (b.handler?.order || 0));
	for (const rule of orderedRules) {
		if (rule.options === false || !rule.handler) continue;
		middleware.push(rule.handler(rule));
	}
	return {
		routeRules,
		routeRuleMiddleware: middleware
	};
}
//#endregion
//#region node_modules/nitro/dist/runtime/internal/error/hooks.mjs
function _captureError(error, type) {
	console.error(`[${type}]`, error);
	useNitroApp().captureError?.(error, { tags: [type] });
}
function trapUnhandledErrors() {
	process.on("unhandledRejection", (error) => _captureError(error, "unhandledRejection"));
	process.on("uncaughtException", (error) => _captureError(error, "uncaughtException"));
}
//#endregion
//#region #nitro/virtual/tracing
var tracingSrvxPlugins = [];
//#endregion
//#region node_modules/nitro/dist/presets/node/runtime/node-server.mjs
var _parsedPort = Number.parseInt(process.env.NITRO_PORT ?? process.env.PORT ?? "");
var port = Number.isNaN(_parsedPort) ? 3e3 : _parsedPort;
var host = process.env.NITRO_HOST || process.env.HOST;
var cert = process.env.NITRO_SSL_CERT;
var key = process.env.NITRO_SSL_KEY;
var nitroApp = useNitroApp();
serve({
	port,
	hostname: host,
	tls: cert && key ? {
		cert,
		key
	} : void 0,
	fetch: nitroApp.fetch,
	plugins: [...tracingSrvxPlugins]
});
trapUnhandledErrors();
var node_server_default = {};
//#endregion
export { node_server_default as default };
