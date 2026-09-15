import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { v as useNavigate } from "../_libs/@tanstack/react-router+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { T as listSuppliers, a as CardTitle, i as CardHeader, m as createSupplier, n as CardContent, o as Button, p as createInvoice, t as Card } from "./card-BCChUMM2.mjs";
import { i as GST_STATUSES } from "./types-CkWEYnMk.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DQqZFPLQ.mjs";
import { i as INVOICE_WARNING, r as INVOICE_STEPS, s as PageHelp } from "./page-help-BKBQxua-.mjs";
import { t as Select } from "./select-Qnm5WtK3.mjs";
import { n as Label, t as Input } from "./label-2D5FOXir.mjs";
import { t as Textarea } from "./textarea-CyoEV95d.mjs";
import { n as toast } from "../_libs/sonner.mjs";
import { i as listCentres } from "./stock-CkyCw_2t.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/invoices.new-7xICBUHA.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
var emptyLine = () => ({
	itemCode: "",
	description: "",
	baleWeightKg: "",
	normalPrice: "",
	discountedPrice: "",
	gstStatus: "inclusive",
	freightAdjustment: "0",
	landedCostAdjustment: "0",
	effectiveDate: (/* @__PURE__ */ new Date()).toISOString().slice(0, 10),
	notes: "",
	quantityOrdered: "",
	quantitySupplied: "",
	lineTotal: ""
});
function InvoiceNewPage() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(InvoiceNewBody, {}) }) });
}
/**
* Shows what the entered per-kg rate actually costs for one bale. This is the
* guard against the per-bale/per-kg mix-up: entering a whole-bale price makes
* this figure explode by the bale weight, which is impossible to miss.
*/
function LineCostPreview({ line }) {
	const weight = Number(line.baleWeightKg);
	const perKg = Number(line.discountedPrice || 0) + Number(line.freightAdjustment || 0) + Number(line.landedCostAdjustment || 0);
	if (!Number.isFinite(weight) || weight <= 0 || !Number.isFinite(perKg) || perKg <= 0) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "sm:col-span-2 text-xs text-muted-foreground",
		children: "Enter bale weight and discounted price to see the cost per bale."
	});
	const perBale = perKg * weight;
	const suspicious = perBale > 1e4;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: `sm:col-span-2 rounded-md px-3 py-2 text-sm ${suspicious ? "border border-danger/40 bg-danger/5 text-danger" : "border border-border bg-muted/30 text-muted-foreground"}`,
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
			className: "font-medium",
			children: [
				"K",
				perKg.toFixed(4),
				"/kg × ",
				weight,
				" kg = K",
				perBale.toLocaleString("en-PG", {
					minimumFractionDigits: 2,
					maximumFractionDigits: 2
				}),
				" ",
				"per bale"
			]
		}), suspicious && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
			className: "block mt-1",
			children: [
				"That is far too high for one bale. Did you enter the whole-bale price instead of the price per kg? Divide by ",
				weight,
				"."
			]
		})]
	});
}
/**
* Proves the invoice was captured completely: the line totals you typed from
* the supplier's document must add up to the document total. A mismatch means
* a line was missed or mistyped, which is far easier to catch here than after
* bales have been priced against it.
*/
function Reconciliation({ lines, invoiceTotal, charges = 0 }) {
	const entered = lines.reduce((a, l) => a + Number(l.lineTotal || 0), 0);
	const doc = Number(invoiceTotal || 0);
	const bales = lines.reduce((a, l) => a + Number(l.quantitySupplied || 0), 0);
	const weight = lines.reduce((a, l) => a + Number(l.quantitySupplied || 0) * Number(l.baleWeightKg || 0), 0);
	if (!(doc > 0) && !(entered > 0)) return null;
	const diff = entered - doc;
	const matches = doc > 0 && Math.abs(diff) < .01;
	const money = (v) => `K${v.toLocaleString("en-PG", {
		minimumFractionDigits: 2,
		maximumFractionDigits: 2
	})}`;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: `rounded-lg border px-4 py-3 text-sm ${matches ? "border-success/40 bg-success/5 text-success" : "border-warning/40 bg-warning/5 text-warning"}`,
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "font-medium",
				children: [
					"Lines total ",
					money(entered),
					doc > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(import_jsx_runtime.Fragment, { children: [" · document total ", money(doc)] }),
					matches && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(import_jsx_runtime.Fragment, { children: " · reconciles" }),
					!matches && doc > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(import_jsx_runtime.Fragment, { children: [" · out by ", money(Math.abs(diff))] })
				]
			}),
			bales > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "mt-1 opacity-90",
				children: [
					bales,
					" bale(s), ",
					weight.toLocaleString(),
					" kg to be received into the centre."
				]
			}),
			charges > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "mt-1 opacity-90",
				children: [
					"Landed charges ",
					money(charges),
					" on top of goods",
					weight > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(import_jsx_runtime.Fragment, { children: [
						" — averaging K",
						(charges / weight).toFixed(4),
						" per kg"
					] }),
					", apportioned across the lines and added to bale cost."
				]
			}),
			!matches && doc > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "mt-1 opacity-90",
				children: "Check for a missing line or a mistyped amount before saving."
			})
		]
	});
}
function InvoiceNewBody() {
	const navigate = useNavigate();
	const [suppliers, setSuppliers] = (0, import_react.useState)([]);
	const [centres, setCentres] = (0, import_react.useState)([]);
	const [centreId, setCentreId] = (0, import_react.useState)("");
	const [invoiceTotal, setInvoiceTotal] = (0, import_react.useState)("");
	const [isImport, setIsImport] = (0, import_react.useState)(false);
	const [wharfage, setWharfage] = (0, import_react.useState)("0");
	const [cartage, setCartage] = (0, import_react.useState)("0");
	const [storage, setStorage] = (0, import_react.useState)("0");
	const [customsDuty, setCustomsDuty] = (0, import_react.useState)("0");
	const [otherCharges, setOtherCharges] = (0, import_react.useState)("0");
	const [chargesNote, setChargesNote] = (0, import_react.useState)("");
	const [supplierId, setSupplierId] = (0, import_react.useState)("");
	const [invoiceNumber, setInvoiceNumber] = (0, import_react.useState)("");
	const [invoiceDate, setInvoiceDate] = (0, import_react.useState)((/* @__PURE__ */ new Date()).toISOString().slice(0, 10));
	const [shipmentRef, setShipmentRef] = (0, import_react.useState)("");
	const [containerRef, setContainerRef] = (0, import_react.useState)("");
	const [evidenceNote, setEvidenceNote] = (0, import_react.useState)("");
	const [lines, setLines] = (0, import_react.useState)([emptyLine()]);
	const [saving, setSaving] = (0, import_react.useState)(false);
	const [showNewSupplier, setShowNewSupplier] = (0, import_react.useState)(false);
	const [newSupName, setNewSupName] = (0, import_react.useState)("");
	const [newSupCode, setNewSupCode] = (0, import_react.useState)("");
	const [newSupNotes, setNewSupNotes] = (0, import_react.useState)("");
	const [creatingSupplier, setCreatingSupplier] = (0, import_react.useState)(false);
	(0, import_react.useEffect)(() => {
		listSuppliers().then(setSuppliers).catch(() => toast.error("Failed to load suppliers"));
		listCentres().then((c) => setCentres(c.map((x) => ({
			id: x.id,
			code: x.code,
			name: x.name
		})))).catch(() => toast.error("Failed to load inventory centres"));
	}, []);
	function updateLine(i, patch) {
		setLines((prev) => prev.map((l, idx) => idx === i ? {
			...l,
			...patch
		} : l));
	}
	async function onCreateSupplier() {
		if (!newSupName.trim() || !newSupCode.trim()) {
			toast.error("Supplier name and short code are both required");
			return;
		}
		setCreatingSupplier(true);
		try {
			const res = await createSupplier({ data: {
				name: newSupName,
				code: newSupCode,
				notes: newSupNotes || void 0
			} });
			setSuppliers(await listSuppliers());
			setSupplierId(String(res.id));
			setShowNewSupplier(false);
			setNewSupName("");
			setNewSupCode("");
			setNewSupNotes("");
			toast.success("Supplier added");
		} catch (err) {
			toast.error(err instanceof Error ? err.message : "Could not add supplier");
		} finally {
			setCreatingSupplier(false);
		}
	}
	async function onSubmit(e) {
		e.preventDefault();
		setSaving(true);
		try {
			const res = await createInvoice({ data: {
				supplierId: Number(supplierId),
				invoiceNumber,
				invoiceDate,
				shipmentRef,
				containerRef,
				evidenceNote,
				centreId: centreId ? Number(centreId) : void 0,
				invoiceTotal: invoiceTotal ? Number(invoiceTotal) : void 0,
				isImport,
				wharfage: isImport ? Number(wharfage || 0) : 0,
				cartage: isImport ? Number(cartage || 0) : 0,
				storage: isImport ? Number(storage || 0) : 0,
				customsDuty: isImport ? Number(customsDuty || 0) : 0,
				otherCharges: isImport ? Number(otherCharges || 0) : 0,
				chargesNote: isImport ? chargesNote || void 0 : void 0,
				lines: lines.map((l) => ({
					itemCode: l.itemCode,
					description: l.description || void 0,
					baleWeightKg: l.baleWeightKg ? Number(l.baleWeightKg) : void 0,
					quantityOrdered: l.quantityOrdered ? Number(l.quantityOrdered) : void 0,
					quantitySupplied: l.quantitySupplied ? Number(l.quantitySupplied) : void 0,
					lineTotal: l.lineTotal ? Number(l.lineTotal) : void 0,
					normalPrice: Number(l.normalPrice),
					discountedPrice: Number(l.discountedPrice),
					gstStatus: l.gstStatus,
					freightAdjustment: Number(l.freightAdjustment || 0),
					landedCostAdjustment: Number(l.landedCostAdjustment || 0),
					effectiveDate: l.effectiveDate,
					notes: l.notes || void 0
				}))
			} });
			toast.success("Invoice registered");
			navigate({
				to: "/invoices/$id",
				params: { id: String(res.id) }
			});
		} catch (err) {
			toast.error(err instanceof Error ? err.message : "Save failed");
		} finally {
			setSaving(false);
		}
	}
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("form", {
		onSubmit,
		className: "space-y-6 max-w-3xl",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", {
					className: "text-xl font-semibold",
					children: "Register supplier invoice"
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
					className: "text-sm text-muted-foreground mt-1",
					children: "Unit cost = discounted price + freight + landed adjustment. Never leave cost blank."
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
					className: "text-sm font-medium text-warning mt-2",
					children: "All prices are PER KILOGRAM, not per bale. A K775 bale weighing 45 kg is entered as 775 ÷ 45 = 17.2222. Check the cost-per-bale figure shown under each line before saving."
				})
			] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(PageHelp, {
				steps: INVOICE_STEPS,
				warning: INVOICE_WARNING
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Invoice header" }) }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "grid sm:grid-cols-2 gap-3",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5 sm:col-span-2",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "flex items-center justify-between gap-2",
								children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Supplier" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
									type: "button",
									variant: "ghost",
									size: "sm",
									onClick: () => setShowNewSupplier((v) => !v),
									children: showNewSupplier ? "Cancel" : "+ New supplier"
								})]
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
								value: supplierId,
								onChange: (e) => setSupplierId(e.target.value),
								required: true,
								children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
									value: "",
									children: suppliers.length === 0 ? "No suppliers yet — add one first" : "Select supplier…"
								}), suppliers.map((s) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("option", {
									value: s.id,
									children: [
										s.name,
										" (",
										s.code,
										")"
									]
								}, s.id))]
							}),
							showNewSupplier && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "mt-2 rounded-lg border border-border p-3 space-y-3",
								children: [
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
										className: "grid sm:grid-cols-2 gap-3",
										children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
											className: "space-y-1.5",
											children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Supplier name" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
												value: newSupName,
												onChange: (e) => setNewSupName(e.target.value),
												placeholder: "Pacific Bulk Apparel"
											})]
										}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
											className: "space-y-1.5",
											children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Short code" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
												value: newSupCode,
												onChange: (e) => setNewSupCode(e.target.value),
												placeholder: "PBA"
											})]
										})]
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
										className: "space-y-1.5",
										children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Notes (optional)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
											value: newSupNotes,
											onChange: (e) => setNewSupNotes(e.target.value),
											placeholder: "e.g. primary mixed-clothing supplier"
										})]
									}),
									/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
										type: "button",
										size: "sm",
										disabled: creatingSupplier,
										onClick: onCreateSupplier,
										children: creatingSupplier ? "Saving…" : "Save supplier"
									})
								]
							})
						]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5 sm:col-span-2",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Allocate to inventory centre" }),
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
								value: centreId,
								onChange: (e) => setCentreId(e.target.value),
								required: true,
								children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
									value: "",
									children: "Select centre…"
								}), centres.map((c) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
									value: c.id,
									children: c.name
								}, c.id))]
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
								className: "text-xs text-muted-foreground",
								children: "Stock is received here first, then transferred out to the shops this centre serves."
							})
						]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Invoice number" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: invoiceNumber,
							onChange: (e) => setInvoiceNumber(e.target.value),
							required: true
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Invoice date" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "date",
							value: invoiceDate,
							onChange: (e) => setInvoiceDate(e.target.value),
							required: true
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Shipment ref" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: shipmentRef,
							onChange: (e) => setShipmentRef(e.target.value)
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Container ref" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: containerRef,
							onChange: (e) => setContainerRef(e.target.value)
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5 sm:col-span-2",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Invoice total from the document (K)" }),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
								type: "number",
								step: "0.01",
								value: invoiceTotal,
								onChange: (e) => setInvoiceTotal(e.target.value),
								placeholder: "31350.00"
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
								className: "text-xs text-muted-foreground",
								children: "The total as printed by the supplier. Line totals below are checked against it."
							})
						]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5 sm:col-span-2",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Evidence attachment note" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Textarea, {
							value: evidenceNote,
							onChange: (e) => setEvidenceNote(e.target.value),
							placeholder: "e.g. PDF scanned to Accounts folder INV-0412"
						})]
					})
				]
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, {
				className: "pb-3",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardTitle, {
					className: "flex items-center gap-2 text-base",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
						type: "checkbox",
						checked: isImport,
						onChange: (e) => setIsImport(e.target.checked)
					}), "Imported shipment — wharfage, cartage, storage, customs"]
				})
			}), isImport && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "grid sm:grid-cols-2 gap-3",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "sm:col-span-2 text-xs text-muted-foreground",
						children: "Enter each charge once for the whole shipment. Handling costs are spread across the lines by weight; customs duty is spread by line value, since duty is assessed on customs value rather than kilograms. The result is added to each bale's cost per kg."
					}),
					[
						[
							"Wharfage (K)",
							wharfage,
							setWharfage
						],
						[
							"Cartage (K)",
							cartage,
							setCartage
						],
						[
							"Storage (K)",
							storage,
							setStorage
						],
						[
							"Customs duty (K)",
							customsDuty,
							setCustomsDuty
						],
						[
							"Other charges (K)",
							otherCharges,
							setOtherCharges
						]
					].map(([label, value, set]) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: label }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "0.01",
							min: "0",
							value,
							onChange: (e) => set(e.target.value)
						})]
					}, label)),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5 sm:col-span-2",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Charges note (agent, entry number)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: chargesNote,
							onChange: (e) => setChargesNote(e.target.value),
							placeholder: "e.g. clearing agent invoice CA-2214, customs entry 88431"
						})]
					})
				]
			})] }),
			lines.map((line, i) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, {
				className: "flex-row items-center justify-between space-y-0",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardTitle, { children: ["Line ", i + 1] }), lines.length > 1 && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
					type: "button",
					variant: "ghost",
					size: "sm",
					onClick: () => setLines((p) => p.filter((_, j) => j !== i)),
					children: "Remove"
				})]
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "grid sm:grid-cols-2 gap-3",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Item code" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: line.itemCode,
							onChange: (e) => updateLine(i, { itemCode: e.target.value }),
							required: true
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Description" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: line.description,
							onChange: (e) => updateLine(i, { description: e.target.value }),
							placeholder: "MIXED BALES 45Kg UNIVERSAL"
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Bale weight kg (each)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "0.001",
							value: line.baleWeightKg,
							onChange: (e) => updateLine(i, { baleWeightKg: e.target.value })
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Quantity ordered" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "1",
							min: "0",
							value: line.quantityOrdered,
							onChange: (e) => updateLine(i, { quantityOrdered: e.target.value })
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Quantity supplied (shipped)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "1",
							min: "0",
							value: line.quantitySupplied,
							onChange: (e) => updateLine(i, { quantitySupplied: e.target.value })
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5 sm:col-span-2",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Line total from the document (K)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "0.01",
							value: line.lineTotal,
							onChange: (e) => updateLine(i, { lineTotal: e.target.value }),
							placeholder: "23250.00"
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Normal price (per kg)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "0.0001",
							value: line.normalPrice,
							onChange: (e) => updateLine(i, { normalPrice: e.target.value }),
							required: true
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Discounted price (per kg)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "0.0001",
							value: line.discountedPrice,
							onChange: (e) => updateLine(i, { discountedPrice: e.target.value }),
							required: true
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(LineCostPreview, { line }),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "GST status" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Select, {
							value: line.gstStatus,
							onChange: (e) => updateLine(i, { gstStatus: e.target.value }),
							children: GST_STATUSES.map((g) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
								value: g,
								children: g
							}, g))
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Effective date" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "date",
							value: line.effectiveDate,
							onChange: (e) => updateLine(i, { effectiveDate: e.target.value }),
							required: true
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Freight adjustment" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "0.0001",
							value: line.freightAdjustment,
							onChange: (e) => updateLine(i, { freightAdjustment: e.target.value })
						})]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Landed-cost adjustment" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "0.0001",
							value: line.landedCostAdjustment,
							onChange: (e) => updateLine(i, { landedCostAdjustment: e.target.value })
						})]
					})
				]
			})] }, i)),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Reconciliation, {
				lines,
				invoiceTotal,
				charges: isImport ? Number(wharfage || 0) + Number(cartage || 0) + Number(storage || 0) + Number(customsDuty || 0) + Number(otherCharges || 0) : 0
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "flex flex-wrap gap-2",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
					type: "button",
					variant: "secondary",
					onClick: () => setLines((p) => [...p, emptyLine()]),
					children: "Add line"
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
					type: "submit",
					disabled: saving,
					children: saving ? "Saving…" : "Save invoice"
				})]
			})
		]
	});
}
//#endregion
export { InvoiceNewPage as component };
