import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { a as CardTitle, i as CardHeader, n as CardContent, o as Button, r as CardDescription, t as Card, v as getMyProfile, x as listInvoices } from "./card-BCChUMM2.mjs";
import { f as canManageStock } from "./types-CkWEYnMk.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DQqZFPLQ.mjs";
import { l as STOCK_STEPS, s as PageHelp, u as STOCK_WARNING } from "./page-help-BKBQxua-.mjs";
import { t as Select } from "./select-Qnm5WtK3.mjs";
import { n as Label, t as Input } from "./label-2D5FOXir.mjs";
import { n as toast } from "../_libs/sonner.mjs";
import { i as listCentres, l as receiveStock, n as listCentreStock, o as listShopStock, r as listCentreUnits, s as listTransfers, t as listBranchesWithCentre, u as transferStock } from "./stock-CkyCw_2t.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/stock-CqzimdRu.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function StockPage() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(StockBody, {}) }) });
}
var kina = (v) => `K${Number(v ?? 0).toLocaleString("en-PG", {
	minimumFractionDigits: 2,
	maximumFractionDigits: 2
})}`;
function StockBody() {
	const [profile, setProfile] = (0, import_react.useState)(null);
	const [centres, setCentres] = (0, import_react.useState)([]);
	const [branches, setBranches] = (0, import_react.useState)([]);
	const [centreStock, setCentreStock] = (0, import_react.useState)([]);
	const [shopStock, setShopStock] = (0, import_react.useState)([]);
	const [transfers, setTransfers] = (0, import_react.useState)([]);
	const [err, setErr] = (0, import_react.useState)(null);
	const [loading, setLoading] = (0, import_react.useState)(true);
	const refresh = (0, import_react.useCallback)(async () => {
		const [cs, ss, tr] = await Promise.all([
			listCentreStock(),
			listShopStock(),
			listTransfers()
		]);
		setCentreStock(cs);
		setShopStock(ss);
		setTransfers(tr);
	}, []);
	(0, import_react.useEffect)(() => {
		(async () => {
			try {
				const [me, c, b] = await Promise.all([
					getMyProfile(),
					listCentres(),
					listBranchesWithCentre()
				]);
				setProfile(me);
				setCentres(c);
				setBranches(b);
				await refresh();
			} catch (e) {
				setErr(e instanceof Error ? e.message : "Failed to load stock");
			} finally {
				setLoading(false);
			}
		})();
	}, [refresh]);
	if (err) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-danger",
		children: err
	});
	if (loading) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-muted-foreground animate-pulse",
		children: "Loading stock…"
	});
	const allowed = profile ? canManageStock(profile.role) : false;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "space-y-6",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", {
				className: "text-xl font-semibold tracking-tight",
				children: "Stock & transfers"
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "text-sm text-muted-foreground mt-1",
				children: "Supplier invoices are allocated to an inventory centre. Stock is received into that centre, then transferred to the shops it serves — freight on each movement is added to the cost of the bales that moved."
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(PageHelp, {
				steps: STOCK_STEPS,
				warning: STOCK_WARNING
			}),
			!allowed && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "rounded-lg border border-warning/30 bg-warning/5 px-4 py-3 text-sm text-warning",
				children: "Your role can view stock but not receive or transfer it. That is done by Accounts or Procurement."
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CentreMap, {
				centres,
				branches
			}),
			allowed && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ReceivePanel, {
				centres,
				onDone: refresh
			}),
			allowed && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(TransferPanel, {
				centres,
				branches,
				onDone: refresh
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, {
				className: "pb-3",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, {
					className: "text-base",
					children: "Held at centres"
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Received but not yet sent to a shop." })]
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, { children: centreStock.length === 0 ? /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "text-sm text-muted-foreground",
				children: "No stock currently held at a centre."
			}) : /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "overflow-x-auto",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("table", {
					className: "w-full text-sm",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("thead", {
						className: "text-xs text-muted-foreground",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("tr", {
							className: "text-left border-b border-border",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3",
									children: "Centre"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3",
									children: "Item"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3",
									children: "Invoice"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3 text-right",
									children: "Units"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3 text-right",
									children: "Weight kg"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 text-right",
									children: "Cost/kg"
								})
							]
						})
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("tbody", { children: centreStock.map((r) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("tr", {
						className: "border-b border-border/50",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3",
								children: r.centre_name
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3 font-medium",
								children: r.item_code
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3 text-muted-foreground",
								children: r.invoice_number
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3 text-right tabular",
								children: r.units
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3 text-right tabular",
								children: Number(r.total_weight).toLocaleString()
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 text-right tabular",
								children: kina(r.unit_cost)
							})
						]
					}, `${r.centre_id}-${r.invoice_line_id}`)) })]
				})
			}) })] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, {
				className: "pb-3",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, {
					className: "text-base",
					children: "At shops, awaiting pricing"
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Delivered stock. Pricing a bale consumes the oldest matching unit and inherits its freight." })]
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, { children: shopStock.length === 0 ? /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "text-sm text-muted-foreground",
				children: "Nothing waiting at a shop."
			}) : /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "overflow-x-auto",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("table", {
					className: "w-full text-sm",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("thead", {
						className: "text-xs text-muted-foreground",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("tr", {
							className: "text-left border-b border-border",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3",
									children: "Shop"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3",
									children: "Item"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3 text-right",
									children: "Units"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 pr-3 text-right",
									children: "Weight kg"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
									className: "py-2 text-right",
									children: "Freight/kg"
								})
							]
						})
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("tbody", { children: shopStock.map((r) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("tr", {
						className: "border-b border-border/50",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3",
								children: r.branch_name
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3 font-medium",
								children: r.item_code
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3 text-right tabular",
								children: r.units
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 pr-3 text-right tabular",
								children: Number(r.total_weight).toLocaleString()
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
								className: "py-2 text-right tabular",
								children: Number(r.avg_freight_per_kg ?? 0).toFixed(4)
							})
						]
					}, `${r.branch_id}-${r.item_code}`)) })]
				})
			}) })] }),
			transfers.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, {
				className: "pb-3",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, {
					className: "text-base",
					children: "Recent transfers"
				})
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, {
				className: "space-y-1",
				children: transfers.slice(0, 25).map((t) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "text-xs text-muted-foreground flex flex-wrap gap-x-3 border-b border-border/40 py-1.5",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
							className: "font-medium text-foreground",
							children: t.unit_number
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: [
							t.centre_name,
							" → ",
							t.branch_name
						] }),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: ["freight ", kina(t.freight_amount)] }),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", { children: t.transferred_at.slice(0, 16).replace("T", " ") }),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", { children: ["by ", t.transferred_by] })
					]
				}, t.id))
			})] })
		]
	});
}
function CentreMap({ centres, branches }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		className: "grid sm:grid-cols-2 gap-3",
		children: centres.map((c) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, {
			className: "pb-2",
			children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, {
				className: "text-base",
				children: c.name
			}), c.notes && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: c.notes })]
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
			className: "text-sm text-muted-foreground",
			children: [
				"Serves:",
				" ",
				branches.filter((b) => b.centre_id === c.id).map((b) => b.name).join(", ") || "no shops yet"
			]
		})] }, c.id))
	});
}
function ReceivePanel({ centres, onDone }) {
	const [open, setOpen] = (0, import_react.useState)(false);
	const [invoices, setInvoices] = (0, import_react.useState)([]);
	const [lines, setLines] = (0, import_react.useState)([]);
	const [invoiceId, setInvoiceId] = (0, import_react.useState)("");
	const [lineId, setLineId] = (0, import_react.useState)("");
	const [centreId, setCentreId] = (0, import_react.useState)("");
	const [qty, setQty] = (0, import_react.useState)("");
	const [busy, setBusy] = (0, import_react.useState)(false);
	(0, import_react.useEffect)(() => {
		if (!open) return;
		listInvoices().then((r) => setInvoices(r.invoices.map((i) => ({
			id: i.id,
			label: `${i.invoice_number} — ${i.supplier_name} (${i.invoice_date})`
		})))).catch(() => toast.error("Could not load invoices"));
	}, [open]);
	(0, import_react.useEffect)(() => {
		if (!invoiceId) {
			setLines([]);
			return;
		}
		import("./card-BCChUMM2.mjs").then((n) => n.O).then((m) => m.getInvoice({ data: { id: Number(invoiceId) } })).then((inv) => setLines(inv.lines.map((l) => ({
			id: l.id,
			label: `${l.itemCode} — ${l.baleWeightKg ?? 0} kg per bale`
		})))).catch(() => toast.error("Could not load invoice lines"));
	}, [invoiceId]);
	async function submit() {
		if (!lineId || !centreId || !qty) {
			toast.error("Invoice line, centre and quantity are all required");
			return;
		}
		setBusy(true);
		try {
			const res = await receiveStock({ data: {
				invoiceLineId: Number(lineId),
				centreId: Number(centreId),
				quantity: Number(qty)
			} });
			toast.success(`Received ${res.created} unit(s): ${res.first} … ${res.last}`);
			setQty("");
			await onDone();
		} catch (e) {
			toast.error(e instanceof Error ? e.message : "Could not receive stock");
		} finally {
			setBusy(false);
		}
	}
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, {
		className: "flex-row items-center justify-between space-y-0 pb-3",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, {
			className: "text-base",
			children: "Receive stock into a centre"
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Book the bales an invoice covers into their centre." })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
			type: "button",
			variant: open ? "ghost" : "default",
			size: "sm",
			onClick: () => setOpen((v) => !v),
			children: open ? "Cancel" : "Receive"
		})]
	}), open && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
		className: "grid sm:grid-cols-2 gap-3",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-1.5 sm:col-span-2",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Invoice" }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
					value: invoiceId,
					onChange: (e) => setInvoiceId(e.target.value),
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
						value: "",
						children: "Select invoice…"
					}), invoices.map((i) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
						value: i.id,
						children: i.label
					}, i.id))]
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-1.5 sm:col-span-2",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Cost line" }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
					value: lineId,
					onChange: (e) => setLineId(e.target.value),
					disabled: !lines.length,
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
						value: "",
						children: lines.length ? "Select item…" : "Choose an invoice first"
					}), lines.map((l) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
						value: l.id,
						children: l.label
					}, l.id))]
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-1.5",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Centre" }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
					value: centreId,
					onChange: (e) => setCentreId(e.target.value),
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
						value: "",
						children: "Select centre…"
					}), centres.map((c) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
						value: c.id,
						children: c.name
					}, c.id))]
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-1.5",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Number of bales" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
					type: "number",
					min: "1",
					step: "1",
					value: qty,
					onChange: (e) => setQty(e.target.value)
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "sm:col-span-2",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
					type: "button",
					disabled: busy,
					onClick: submit,
					children: busy ? "Receiving…" : "Receive into centre"
				})
			})
		]
	})] });
}
function TransferPanel({ centres, branches, onDone }) {
	const [open, setOpen] = (0, import_react.useState)(false);
	const [centreId, setCentreId] = (0, import_react.useState)("");
	const [branchId, setBranchId] = (0, import_react.useState)("");
	const [units, setUnits] = (0, import_react.useState)([]);
	const [selected, setSelected] = (0, import_react.useState)([]);
	const [freight, setFreight] = (0, import_react.useState)("0");
	const [reference, setReference] = (0, import_react.useState)("");
	const [busy, setBusy] = (0, import_react.useState)(false);
	(0, import_react.useEffect)(() => {
		setSelected([]);
		setBranchId("");
		if (!centreId) {
			setUnits([]);
			return;
		}
		listCentreUnits({ data: { centreId: Number(centreId) } }).then(setUnits).catch(() => toast.error("Could not load centre stock"));
	}, [centreId]);
	const eligible = branches.filter((b) => !centreId || b.centre_id === Number(centreId));
	const totalWeight = units.filter((u) => selected.includes(u.id)).reduce((a, u) => a + Number(u.weight_kg), 0);
	const freightPerKg = totalWeight > 0 ? Number(freight || 0) / totalWeight : 0;
	async function submit() {
		if (!selected.length || !branchId) {
			toast.error("Select at least one bale and a destination shop");
			return;
		}
		setBusy(true);
		try {
			const res = await transferStock({ data: {
				unitIds: selected,
				toBranchId: Number(branchId),
				freightAmount: Number(freight || 0),
				reference: reference || void 0
			} });
			toast.success(`Moved ${res.moved} bale(s) to ${res.branch} — freight ${res.freightPerKg.toFixed(4)}/kg`);
			setSelected([]);
			setFreight("0");
			setReference("");
			if (centreId) setUnits(await listCentreUnits({ data: { centreId: Number(centreId) } }));
			await onDone();
		} catch (e) {
			toast.error(e instanceof Error ? e.message : "Transfer failed");
		} finally {
			setBusy(false);
		}
	}
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, {
		className: "flex-row items-center justify-between space-y-0 pb-3",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, {
			className: "text-base",
			children: "Transfer stock to a shop"
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Freight entered here is spread across the weight moved and added to those bales' cost." })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
			type: "button",
			variant: open ? "ghost" : "default",
			size: "sm",
			onClick: () => setOpen((v) => !v),
			children: open ? "Cancel" : "Transfer"
		})]
	}), open && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
		className: "space-y-3",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "grid sm:grid-cols-2 gap-3",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "From centre" }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
						value: centreId,
						onChange: (e) => setCentreId(e.target.value),
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: "",
							children: "Select centre…"
						}), centres.map((c) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: c.id,
							children: c.name
						}, c.id))]
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "To shop" }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
						value: branchId,
						onChange: (e) => setBranchId(e.target.value),
						disabled: !centreId,
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: "",
							children: centreId ? "Select shop…" : "Choose a centre first"
						}), eligible.map((b) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: b.id,
							children: b.name
						}, b.id))]
					})]
				})]
			}),
			centreId && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "rounded-lg border border-border",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "flex items-center justify-between px-3 py-2 border-b border-border text-sm",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						className: "font-medium",
						children: [
							units.length,
							" bale(s) available · ",
							selected.length,
							" selected"
						]
					}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "flex gap-2",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
							type: "button",
							variant: "ghost",
							size: "sm",
							onClick: () => setSelected(units.map((u) => u.id)),
							children: "Select all"
						}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
							type: "button",
							variant: "ghost",
							size: "sm",
							onClick: () => setSelected([]),
							children: "Clear"
						})]
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "max-h-64 overflow-y-auto divide-y divide-border/50",
					children: [units.length === 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "text-sm text-muted-foreground px-3 py-3",
						children: "No stock held at this centre."
					}), units.map((u) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", {
						className: "flex items-center gap-3 px-3 py-2 text-sm cursor-pointer hover:bg-accent/30",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
								type: "checkbox",
								checked: selected.includes(u.id),
								onChange: (e) => setSelected((prev) => e.target.checked ? [...prev, u.id] : prev.filter((x) => x !== u.id))
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
								className: "font-medium",
								children: u.unit_number
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
								className: "text-muted-foreground",
								children: u.item_code
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
								className: "text-muted-foreground ml-auto tabular",
								children: [
									Number(u.weight_kg),
									" kg · ",
									kina(u.unit_cost),
									"/kg"
								]
							})
						]
					}, u.id))]
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "grid sm:grid-cols-2 gap-3",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Total freight for this movement (K)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
						type: "number",
						step: "0.01",
						min: "0",
						value: freight,
						onChange: (e) => setFreight(e.target.value)
					})]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Reference (truck, docket, carrier)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
						value: reference,
						onChange: (e) => setReference(e.target.value)
					})]
				})]
			}),
			selected.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "rounded-md border border-border bg-muted/30 px-3 py-2 text-sm text-muted-foreground",
				children: [
					selected.length,
					" bale(s), ",
					totalWeight.toLocaleString(),
					" kg — freight works out to",
					" ",
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
						className: "font-medium text-foreground",
						children: [
							"K",
							freightPerKg.toFixed(4),
							"/kg"
						]
					}),
					", added to the cost of each bale moved."
				]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
				type: "button",
				disabled: busy,
				onClick: submit,
				children: busy ? "Transferring…" : "Transfer to shop"
			})
		]
	})] });
}
//#endregion
export { StockPage as component };
