import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { v as useNavigate } from "../_libs/@tanstack/react-router+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { C as listPricers, E as previewGp, a as CardTitle, f as createBale, i as CardHeader, n as CardContent, o as Button, r as CardDescription, t as Card } from "./card-BCChUMM2.mjs";
import { r as formatKina } from "./gp-CHeo_wqJ.mjs";
import { t as BRANCHES } from "./types-CkWEYnMk.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DQqZFPLQ.mjs";
import { a as PROCESS_BALE_STEPS, o as PROCESS_BALE_WARNING, s as PageHelp } from "./page-help-BKBQxua-.mjs";
import { n as GpBadge, t as DecisionBadge } from "./status-badge-DTonMklg.mjs";
import { t as Select } from "./select-Qnm5WtK3.mjs";
import { n as Label, t as Input } from "./label-2D5FOXir.mjs";
import { t as Textarea } from "./textarea-CyoEV95d.mjs";
import { n as toast } from "../_libs/sonner.mjs";
import { a as listPricingOptions, c as nextBaleNumber } from "./stock-CkyCw_2t.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/bales.new-xuLuSE58.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function BaleNewPage() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(BaleNewBody, {}) }) });
}
function BaleNewBody() {
	const navigate = useNavigate();
	const [baleNumber, setBaleNumber] = (0, import_react.useState)("");
	const [branch, setBranch] = (0, import_react.useState)(BRANCHES[0]);
	const [processDate, setProcessDate] = (0, import_react.useState)((/* @__PURE__ */ new Date()).toISOString().slice(0, 10));
	const [itemCode, setItemCode] = (0, import_react.useState)("");
	const [weightKg, setWeightKg] = (0, import_react.useState)("");
	const [invoiceLineId, setInvoiceLineId] = (0, import_react.useState)("");
	const [options, setOptions] = (0, import_react.useState)([]);
	const [pricers, setPricers] = (0, import_react.useState)([]);
	const [doneToday, setDoneToday] = (0, import_react.useState)(0);
	const [aQty, setAQty] = (0, import_react.useState)("0");
	const [aValue, setAValue] = (0, import_react.useState)("0");
	const [aReducedQty, setAReducedQty] = (0, import_react.useState)("0");
	const [aReducedValue, setAReducedValue] = (0, import_react.useState)("0");
	const [bQty, setBQty] = (0, import_react.useState)("0");
	const [bValue, setBValue] = (0, import_react.useState)("0");
	const [cQty, setCQty] = (0, import_react.useState)("0");
	const [cValue, setCValue] = (0, import_react.useState)("0");
	const [qualityNotes, setQualityNotes] = (0, import_react.useState)("");
	const [pricerName, setPricerName] = (0, import_react.useState)("");
	const [photoNote, setPhotoNote] = (0, import_react.useState)("");
	const [quality, setQuality] = (0, import_react.useState)(false);
	const [preview, setPreview] = (0, import_react.useState)(null);
	const [saving, setSaving] = (0, import_react.useState)(false);
	(0, import_react.useEffect)(() => {
		listPricers({ data: { branch } }).then((names) => {
			setPricers(names);
			setPricerName((cur) => cur && !names.includes(cur) ? "" : cur);
		}).catch(() => setPricers([]));
	}, [branch]);
	(0, import_react.useEffect)(() => {
		listPricingOptions({ data: { branch } }).then(setOptions).catch(() => setOptions([]));
		setItemCode("");
		setWeightKg("");
		setInvoiceLineId("");
	}, [branch]);
	(0, import_react.useEffect)(() => {
		if (!branch || !processDate) return;
		nextBaleNumber({ data: {
			branch,
			processDate
		} }).then((r) => {
			setBaleNumber(r.next);
			setDoneToday(r.usedToday);
		}).catch(() => void 0);
	}, [branch, processDate]);
	const selectedOption = options.find((o) => String(o.invoiceLineId) === invoiceLineId) ?? null;
	function chooseOption(lineId) {
		const opt = options.find((o) => String(o.invoiceLineId) === lineId);
		if (!opt) {
			setInvoiceLineId("");
			return;
		}
		setInvoiceLineId(lineId);
		setItemCode(opt.itemCode);
		if (opt.baleWeightKg != null) setWeightKg(String(opt.baleWeightKg));
	}
	(0, import_react.useEffect)(() => {
		if (!invoiceLineId || !weightKg) {
			setPreview(null);
			return;
		}
		const t = setTimeout(() => {
			previewGp({ data: {
				invoiceLineId: Number(invoiceLineId),
				weightKg: Number(weightKg),
				aQty: Number(aQty) || 0,
				aValue: Number(aValue) || 0,
				bQty: Number(bQty) || 0,
				bValue: Number(bValue) || 0,
				cQty: Number(cQty) || 0,
				cValue: Number(cValue) || 0,
				itemCode,
				isQualityException: quality
			} }).then(setPreview).catch(() => setPreview(null));
		}, 250);
		return () => clearTimeout(t);
	}, [
		invoiceLineId,
		weightKg,
		aQty,
		aValue,
		bQty,
		bValue,
		cQty,
		cValue,
		itemCode,
		quality
	]);
	async function onSubmit(e) {
		e.preventDefault();
		if (!invoiceLineId) {
			toast.error("Select the invoice cost line for this shipment. Never assume a cost.");
			return;
		}
		setSaving(true);
		try {
			const res = await createBale({ data: {
				baleNumber,
				branch,
				processDate,
				itemCode,
				weightKg: Number(weightKg),
				invoiceLineId: Number(invoiceLineId),
				aQty: Number(aQty) || 0,
				aValue: Number(aValue) || 0,
				aReducedQty: Number(aReducedQty) || 0,
				aReducedValue: Number(aReducedValue) || 0,
				bQty: Number(bQty) || 0,
				bValue: Number(bValue) || 0,
				cQty: Number(cQty) || 0,
				cValue: Number(cValue) || 0,
				qualityNotes,
				pricerName,
				photoNote,
				isQualityException: quality
			} });
			toast.success(`Bale submitted · ${res.status} · GP ${res.gpPct.toFixed(2)}%`);
			navigate({
				to: "/bales/$id",
				params: { id: String(res.id) }
			});
		} catch (err) {
			toast.error(err instanceof Error ? err.message : "Submit failed");
		} finally {
			setSaving(false);
		}
	}
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("form", {
		onSubmit,
		className: "space-y-6 max-w-3xl",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("h1", {
				className: "text-xl font-semibold",
				children: "Bale processing"
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
				className: "text-sm text-muted-foreground mt-1",
				children: "Link every bale to a specific invoice cost. System auto-holds below-target GP for recheck."
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(PageHelp, {
				steps: PROCESS_BALE_STEPS,
				warning: PROCESS_BALE_WARNING
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Identity" }) }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "grid sm:grid-cols-2 gap-3",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Field, {
						label: "Branch",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Select, {
							value: branch,
							onChange: (e) => setBranch(e.target.value),
							children: BRANCHES.map((b) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
								value: b,
								children: b
							}, b))
						})
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Field, {
						label: "Date",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "date",
							value: processDate,
							onChange: (e) => setProcessDate(e.target.value),
							required: true
						})
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "space-y-1.5",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Bale number" }),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
								value: baleNumber,
								onChange: (e) => setBaleNumber(e.target.value),
								required: true,
								placeholder: "e.g. 07"
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
								className: "text-xs text-muted-foreground",
								children: doneToday === 0 ? "First bale of the day at this shop." : `${doneToday} already done here today — this is the next in sequence.`
							})
						]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "sm:col-span-2 space-y-1.5",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Item to price (required)" }),
							/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
								value: invoiceLineId,
								onChange: (e) => chooseOption(e.target.value),
								required: true,
								children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
									value: "",
									children: options.length ? "Select the item…" : "No invoices registered yet"
								}), options.map((o) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("option", {
									value: o.invoiceLineId,
									children: [
										o.itemCode,
										o.description ? ` — ${o.description}` : "",
										o.baleWeightKg != null ? ` · ${o.baleWeightKg} kg` : "",
										` · inv ${o.invoiceNumber}`,
										o.unitsAvailable > 0 ? ` · ${o.unitsAvailable} in stock here` : " · none in stock here"
									]
								}, o.invoiceLineId))]
							}),
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
								className: "text-xs text-muted-foreground",
								children: "Sets the item code, bale weight and invoice cost together. Stock waiting at this shop is listed first. Prices change between invoices — the shipment matters."
							}),
							selectedOption && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: `rounded-md border px-3 py-2 text-xs ${selectedOption.unitsAvailable > 0 ? "border-border bg-muted/30 text-muted-foreground" : "border-warning/40 bg-warning/5 text-warning"}`,
								children: [
									selectedOption.supplierName,
									" invoice ",
									selectedOption.invoiceNumber,
									" ·",
									" ",
									formatKina(selectedOption.unitCost),
									"/kg from ",
									selectedOption.effectiveDate,
									selectedOption.unitsAvailable === 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(import_jsx_runtime.Fragment, { children: [
										" · no stock recorded at ",
										branch,
										" — pricing will proceed with zero freight."
									] })
								]
							})
						]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Field, {
						label: "Item code",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: itemCode,
							onChange: (e) => setItemCode(e.target.value.toUpperCase()),
							required: true,
							readOnly: !!selectedOption
						})
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Field, {
						label: "Weight (kg)",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							type: "number",
							step: "0.001",
							value: weightKg,
							onChange: (e) => setWeightKg(e.target.value),
							required: true
						})
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "sm:col-span-2 space-y-1.5",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Pricer" }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Select, {
							value: pricerName,
							onChange: (e) => setPricerName(e.target.value),
							required: true,
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
								value: "",
								children: pricers.length ? "Select who priced this bale…" : "No staff found"
							}), pricers.map((p) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
								value: p,
								children: p
							}, p))]
						})]
					})
				]
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Grades" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Enter quantity and sales value for each grade" })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "space-y-3",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(GradeRow, {
						label: "A-grade (total)",
						qty: aQty,
						value: aValue,
						onQty: setAQty,
						onValue: setAValue
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(GradeRow, {
						label: "↳ of which reduced A",
						qty: aReducedQty,
						value: aReducedValue,
						onQty: setAReducedQty,
						onValue: setAReducedValue
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
						className: "text-xs text-muted-foreground -mt-1",
						children: "Reduced A = colour-faded, old-fashion, oversized or slow-moving A Grade items sold at the reduced A price (e.g. K8 instead of K12). They stay A Grade — part of the A totals above."
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(GradeRow, {
						label: "B-grade",
						qty: bQty,
						value: bValue,
						onQty: setBQty,
						onValue: setBValue
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(GradeRow, {
						label: "C-grade",
						qty: cQty,
						value: cValue,
						onQty: setCQty,
						onValue: setCValue
					})
				]
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Quality & notes" }) }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "space-y-3",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("label", {
						className: "flex items-center gap-2 text-sm min-h-11",
						children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("input", {
							type: "checkbox",
							checked: quality,
							onChange: (e) => setQuality(e.target.checked),
							className: "h-4 w-4"
						}), "Poor-quality / disputed stock (exception path)"]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Field, {
						label: "Quality notes",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Textarea, {
							value: qualityNotes,
							onChange: (e) => setQualityNotes(e.target.value)
						})
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Field, {
						label: "Photo reference (where quality disputed)",
						children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
							value: photoNote,
							onChange: (e) => setPhotoNote(e.target.value),
							placeholder: "e.g. photo folder BALE-07-WAIGANI"
						})
					})
				]
			})] }),
			preview && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, {
				className: "border-primary/30",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Live GP calculation" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: preview.message })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
					className: "grid grid-cols-2 sm:grid-cols-4 gap-3 text-sm",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "Total qty",
							value: String(preview.totalQty)
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "Sales",
							value: formatKina(preview.totalSales)
						}),
						preview.costTotal != null && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "Cost",
							value: formatKina(preview.costTotal)
						}),
						preview.gpAmount != null && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "GP amount",
							value: formatKina(preview.gpAmount)
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "col-span-2 sm:col-span-4 flex flex-wrap items-center gap-2",
							children: [
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
									className: "text-muted-foreground text-xs",
									children: "GP%"
								}),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)(GpBadge, { gpPct: preview.gpPct }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsx)(DecisionBadge, { decision: preview.suggestedDecision }),
								/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("span", {
									className: "text-xs text-muted-foreground",
									children: [
										"A ",
										preview.aPct.toFixed(1),
										"% · B ",
										preview.bPct.toFixed(1),
										"% · C ",
										preview.cPct.toFixed(1),
										"%"
									]
								})
							]
						})
					]
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
				type: "submit",
				disabled: saving,
				className: "w-full sm:w-auto",
				children: saving ? "Submitting…" : "Submit bale report"
			})
		]
	});
}
function Field({ label, children }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "space-y-1.5",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: label }), children]
	});
}
function GradeRow({ label, qty, value, onQty, onValue }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "grid grid-cols-3 gap-2 items-end",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "text-sm font-medium pb-2",
				children: label
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-1",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, {
					className: "text-xs",
					children: "Qty"
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
					type: "number",
					step: "0.001",
					value: qty,
					onChange: (e) => onQty(e.target.value)
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-1",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, {
					className: "text-xs",
					children: "Value (K)"
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
					type: "number",
					step: "0.01",
					value,
					onChange: (e) => onValue(e.target.value)
				})]
			})
		]
	});
}
function Stat({ label, value }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "rounded-lg bg-muted/40 px-3 py-2",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
			className: "text-xs text-muted-foreground",
			children: label
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
			className: "font-medium tabular mt-0.5",
			children: value
		})]
	});
}
//#endregion
export { BaleNewPage as component };
