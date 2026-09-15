import { o as __toESM } from "../_runtime.mjs";
import { n as require_react } from "../_libs/@radix-ui/react-compose-refs+[...].mjs";
import { g as Link } from "../_libs/@tanstack/react-router+[...].mjs";
import { i as require_jsx_runtime } from "../_libs/@radix-ui/react-label+[...].mjs";
import { D as releaseBale, a as CardTitle, h as getBale, i as CardHeader, k as submitRecheck, n as CardContent, o as Button, r as CardDescription, t as Card, u as approveBale } from "./card-BCChUMM2.mjs";
import { r as formatKina } from "./gp-CHeo_wqJ.mjs";
import { a as RELEASE_TYPES, n as DECISIONS, o as RELEASE_TYPE_LABELS, r as DECISION_LABELS } from "./types-CkWEYnMk.mjs";
import { d as Copy } from "../_libs/lucide-react.mjs";
import { n as AuthGate, t as AppShell } from "./auth-gate-DQqZFPLQ.mjs";
import { c as RECHECK_STEPS, s as PageHelp } from "./page-help-BKBQxua-.mjs";
import { n as GpBadge, r as StatusBadge, t as DecisionBadge } from "./status-badge-DTonMklg.mjs";
import { t as Select } from "./select-Qnm5WtK3.mjs";
import { t as Route } from "./bales._id-B3kLPsk6.mjs";
import { n as Label, t as Input } from "./label-2D5FOXir.mjs";
import { t as Textarea } from "./textarea-CyoEV95d.mjs";
import { n as toast } from "../_libs/sonner.mjs";
//#region node_modules/.nitro/vite/services/ssr/assets/bales._id-B4QqGIDL.js
var import_react = /* @__PURE__ */ __toESM(require_react());
var import_jsx_runtime = require_jsx_runtime();
function BaleDetailPage() {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AuthGate, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(AppShell, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(BaleDetailBody, {}) }) });
}
function BaleDetailBody() {
	const { id } = Route.useParams();
	const [data, setData] = (0, import_react.useState)(null);
	const [err, setErr] = (0, import_react.useState)(null);
	const reload = (0, import_react.useCallback)(() => {
		getBale({ data: { id: Number(id) } }).then(setData).catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
	}, [id]);
	(0, import_react.useEffect)(() => {
		reload();
	}, [reload]);
	if (err) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-danger",
		children: err
	});
	if (!data) return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("p", {
		className: "text-sm text-muted-foreground animate-pulse",
		children: "Loading bale…"
	});
	const { bale, versions, releases, whatsapp } = data;
	const current = versions.find((v) => v.version === bale.currentVersion) ?? versions[versions.length - 1];
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "space-y-6",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
				variant: "ghost",
				size: "sm",
				asChild: true,
				className: "mb-2 -ml-2",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Link, {
					to: "/bales",
					children: "Back to bales"
				})
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
				className: "flex flex-col sm:flex-row sm:items-start justify-between gap-3",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("h1", {
						className: "text-xl font-semibold",
						children: [
							"Bale #",
							bale.baleNumber,
							" · ",
							bale.itemCode,
							bale.description ? ` – ${bale.description}` : ""
						]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("p", {
						className: "text-sm text-muted-foreground mt-1",
						children: [
							bale.branch,
							" · ",
							bale.processDate,
							" · Pricer ",
							bale.pricerName
						]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
						className: "flex flex-wrap gap-2 mt-2",
						children: [
							/* @__PURE__ */ (0, import_jsx_runtime.jsx)(StatusBadge, { status: bale.status }),
							current && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(DecisionBadge, { decision: current.decision }),
							current && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(GpBadge, { gpPct: current.gpPct }),
							bale.isQualityException && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
								className: "text-xs text-warning border border-warning/30 rounded-md px-2 py-0.5",
								children: "Quality exception (excluded from normal GP performance)"
							})
						]
					})
				] })
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "grid sm:grid-cols-2 lg:grid-cols-4 gap-3 text-sm",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Meta, {
						label: "Invoice",
						value: bale.invoiceNumber
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Meta, {
						label: "Shipment",
						value: bale.shipmentRef ?? "—"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Meta, {
						label: "Supplier",
						value: `${bale.supplierName} (${bale.supplierCode})`
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Meta, {
						label: "Cost effective",
						value: data.canSeeCost && bale.unitCost != null ? `${formatKina(bale.unitCost)}/kg · ${bale.costEffectiveDate}` : bale.costEffectiveDate
					})
				]
			}),
			current && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardTitle, { children: ["Current version v", current.version] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Totals from this version only — summaries must not double-count" })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardContent, {
				className: "space-y-4",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "grid grid-cols-2 sm:grid-cols-4 gap-3 text-sm",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "Total qty",
							value: String(current.totalQty)
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "Sales",
							value: formatKina(current.totalSales)
						}),
						"costTotal" in current && current.costTotal != null && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "Cost",
							value: formatKina(current.costTotal)
						}),
						"gpAmount" in current && current.gpAmount != null && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "GP",
							value: formatKina(current.gpAmount)
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "Weight",
							value: `${bale.weightKg} kg`
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Stat, {
							label: "GP%",
							value: `${current.gpPct.toFixed(2)}%`
						})
					]
				}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(GradeBreakdown, { v: current })]
			})] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, {
				className: "flex-row items-center justify-between space-y-0",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "WhatsApp message" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Branch, date, decision, sales, GP% and the action. No supplier cost or GP amount — but sales and GP% together do imply cost, so share with supervisors and above." })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Button, {
					variant: "secondary",
					size: "sm",
					onClick: async () => {
						await navigator.clipboard.writeText(whatsapp);
						toast.success("Copied");
					},
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Copy, { className: "h-4 w-4" }), "Copy"]
				})]
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)("pre", {
				className: "whitespace-pre-wrap rounded-lg bg-muted/50 border border-border p-4 text-sm font-mono",
				children: whatsapp
			}) })] }),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Version history (audit)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Original submissions are never overwritten or deleted" })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, {
				className: "space-y-3",
				children: [...versions].reverse().map((v) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "rounded-lg border border-border p-3 text-sm",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "flex flex-wrap items-center justify-between gap-2",
							children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
								className: "font-medium",
								children: [
									"Version ",
									v.version,
									v.isLatestApproved && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
										className: "ml-2 text-xs text-success",
										children: "latest approved"
									}),
									v.version === bale.currentVersion && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("span", {
										className: "ml-2 text-xs text-primary",
										children: "current"
									})
								]
							}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(GpBadge, { gpPct: v.gpPct })]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "text-xs text-muted-foreground mt-1",
							children: [
								"Submitted by ",
								v.submittedBy,
								" · ",
								new Date(v.submittedAt).toLocaleString(),
								v.approvedBy && ` · Approved by ${v.approvedBy}`
							]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "mt-2 flex flex-wrap gap-2",
							children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(DecisionBadge, { decision: v.decision ?? v.suggestedDecision })
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "mt-2 text-xs tabular text-muted-foreground",
							children: [
								"Sales ",
								formatKina(v.totalSales),
								"costTotal" in v && v.costTotal != null ? ` · Cost ${formatKina(v.costTotal)}` : "",
								" · A/B/C ",
								v.aQty,
								"/",
								v.bQty,
								"/",
								v.cQty,
								v.aReducedQty > 0 && ` · reduced A ${v.aReducedQty}`
							]
						}),
						v.overrideReason && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "mt-2 text-xs text-warning",
							children: ["Override reason: ", v.overrideReason]
						}),
						v.notes && /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
							className: "mt-1 text-xs",
							children: v.notes
						})
					]
				}, v.id))
			})] }),
			data.canRecheck && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(PageHelp, {
				title: "How to recheck this bale",
				steps: RECHECK_STEPS,
				warning: "The recheck panel only appears on bales that are on hold. If you cannot see it, the bale has already been approved or released and there is nothing to do on it."
			}),
			data.canRecheck && bale.status === "hold" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(RecheckForm, {
				baleId: bale.id,
				current,
				onDone: reload
			}),
			data.canApprove && (bale.status === "hold" || bale.status === "submitted") && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ApproveForm, {
				baleId: bale.id,
				current,
				onDone: reload
			}),
			data.canApprove && bale.status === "approved" && /* @__PURE__ */ (0, import_jsx_runtime.jsx)(ReleaseForm, {
				baleId: bale.id,
				branch: bale.branch,
				onDone: reload
			}),
			releases.length > 0 && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardHeader, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Release to rail" }) }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, {
				className: "space-y-2 text-sm",
				children: releases.map((r) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "rounded-lg border border-border p-3",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "font-medium",
							children: [
								r.releaseType,
								" · ",
								new Date(r.releasedAt).toLocaleString()
							]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "text-xs text-muted-foreground mt-1",
							children: [
								"By ",
								r.approvedBy,
								" · Qty ",
								r.quantity,
								" · Sales ",
								formatKina(r.salesValue)
							]
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
							className: "text-xs mt-1",
							children: [
								"Rail: ",
								r.railAllocation ?? "—",
								" · Store: ",
								r.storeAllocation ?? "—"
							]
						})
					]
				}, r.id))
			})] })
		]
	});
}
function RecheckForm({ baleId, current, onDone }) {
	const [aQty, setAQty] = (0, import_react.useState)(String(current?.aQty ?? 0));
	const [aValue, setAValue] = (0, import_react.useState)(String(current?.aValue ?? 0));
	const [aReducedQty, setAReducedQty] = (0, import_react.useState)(String(current?.aReducedQty ?? 0));
	const [aReducedValue, setAReducedValue] = (0, import_react.useState)(String(current?.aReducedValue ?? 0));
	const [bQty, setBQty] = (0, import_react.useState)(String(current?.bQty ?? 0));
	const [bValue, setBValue] = (0, import_react.useState)(String(current?.bValue ?? 0));
	const [cQty, setCQty] = (0, import_react.useState)(String(current?.cQty ?? 0));
	const [cValue, setCValue] = (0, import_react.useState)(String(current?.cValue ?? 0));
	const [notes, setNotes] = (0, import_react.useState)("");
	const [saving, setSaving] = (0, import_react.useState)(false);
	async function submit(e) {
		e.preventDefault();
		setSaving(true);
		try {
			const res = await submitRecheck({ data: {
				baleId,
				aQty: Number(aQty),
				aValue: Number(aValue),
				aReducedQty: Number(aReducedQty) || 0,
				aReducedValue: Number(aReducedValue) || 0,
				bQty: Number(bQty),
				bValue: Number(bValue),
				cQty: Number(cQty),
				cValue: Number(cValue),
				notes
			} });
			toast.success(`Recheck v${res.version} saved · GP ${res.gpPct.toFixed(2)}%`);
			onDone();
		} catch (err) {
			toast.error(err instanceof Error ? err.message : "Failed");
		} finally {
			setSaving(false);
		}
	}
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, {
		className: "border-warning/40",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Supervisor recheck" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Creates a new version — original remains in the audit trail" })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("form", {
			onSubmit: submit,
			className: "space-y-3",
			children: [
				/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "grid sm:grid-cols-3 gap-2",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Num, {
							label: "A qty",
							v: aQty,
							set: setAQty
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Num, {
							label: "A value",
							v: aValue,
							set: setAValue
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Num, {
							label: "Reduced A qty (of A)",
							v: aReducedQty,
							set: setAReducedQty
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Num, {
							label: "Reduced A value",
							v: aReducedValue,
							set: setAReducedValue
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Num, {
							label: "B qty",
							v: bQty,
							set: setBQty
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Num, {
							label: "B value",
							v: bValue,
							set: setBValue
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Num, {
							label: "C qty",
							v: cQty,
							set: setCQty
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Num, {
							label: "C value",
							v: cValue,
							set: setCValue
						})
					]
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Recheck notes" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Textarea, {
						value: notes,
						onChange: (e) => setNotes(e.target.value)
					})]
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
					type: "submit",
					disabled: saving,
					children: saving ? "Saving…" : "Submit revised version"
				})
			]
		}) })]
	});
}
function ApproveForm({ baleId, current, onDone }) {
	const [decision, setDecision] = (0, import_react.useState)(current?.suggestedDecision || "HOLD_RECHECK_PRICING");
	const [releaseType, setReleaseType] = (0, import_react.useState)("normal");
	const [overrideReason, setOverrideReason] = (0, import_react.useState)("");
	const [notes, setNotes] = (0, import_react.useState)("");
	const [saving, setSaving] = (0, import_react.useState)(false);
	async function submit(e) {
		e.preventDefault();
		setSaving(true);
		try {
			await approveBale({ data: {
				baleId,
				decision,
				releaseType: decision === "RELEASE_APPROVED" || decision === "RELEASE_APPROVED_WITH_CONTROL" ? releaseType : void 0,
				overrideReason: overrideReason || void 0,
				notes: notes || void 0
			} });
			toast.success("Decision recorded");
			onDone();
		} catch (err) {
			toast.error(err instanceof Error ? err.message : "Failed");
		} finally {
			setSaving(false);
		}
	}
	const isOverride = current && decision !== current.suggestedDecision;
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, {
		className: "border-primary/40",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Management decision" }), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardDescription, { children: [
			"Suggested: ",
			current ? DECISION_LABELS[current.suggestedDecision] : "—",
			". Override requires a reason."
		] })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("form", {
			onSubmit: submit,
			className: "space-y-3",
			children: [
				/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Decision" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Select, {
						value: decision,
						onChange: (e) => setDecision(e.target.value),
						children: DECISIONS.map((d) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: d,
							children: DECISION_LABELS[d]
						}, d))
					})]
				}),
				(decision === "RELEASE_APPROVED" || decision === "RELEASE_APPROVED_WITH_CONTROL") && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Release type" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Select, {
						value: releaseType,
						onChange: (e) => setReleaseType(e.target.value),
						children: RELEASE_TYPES.map((t) => /* @__PURE__ */ (0, import_jsx_runtime.jsx)("option", {
							value: t,
							children: RELEASE_TYPE_LABELS[t]
						}, t))
					})]
				}),
				isOverride && /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Override reason (required)" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Textarea, {
						value: overrideReason,
						onChange: (e) => setOverrideReason(e.target.value),
						required: true
					})]
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
					className: "space-y-1.5",
					children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Notes" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Textarea, {
						value: notes,
						onChange: (e) => setNotes(e.target.value)
					})]
				}),
				/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
					type: "submit",
					disabled: saving,
					children: saving ? "Saving…" : "Record decision"
				})
			]
		}) })]
	});
}
function ReleaseForm({ baleId, branch, onDone }) {
	const [rail, setRail] = (0, import_react.useState)("Rail A");
	const [store, setStore] = (0, import_react.useState)(branch);
	const [saving, setSaving] = (0, import_react.useState)(false);
	async function submit(e) {
		e.preventDefault();
		setSaving(true);
		try {
			await releaseBale({ data: {
				baleId,
				railAllocation: rail,
				storeAllocation: store
			} });
			toast.success("Released to rail");
			onDone();
		} catch (err) {
			toast.error(err instanceof Error ? err.message : "Failed");
		} finally {
			setSaving(false);
		}
	}
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)(Card, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsxs)(CardHeader, { children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardTitle, { children: "Release to rail" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardDescription, { children: "Only available after management approval" })] }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(CardContent, { children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("form", {
		onSubmit: submit,
		className: "space-y-3 max-w-md",
		children: [
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-1.5",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Rail allocation" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
					value: rail,
					onChange: (e) => setRail(e.target.value)
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
				className: "space-y-1.5",
				children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, { children: "Store allocation" }), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
					value: store,
					onChange: (e) => setStore(e.target.value)
				})]
			}),
			/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Button, {
				type: "submit",
				disabled: saving,
				children: saving ? "Releasing…" : "Confirm release"
			})
		]
	}) })] });
}
function Meta({ label, value }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "rounded-lg border border-border bg-card px-3 py-2.5",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
			className: "text-xs text-muted-foreground",
			children: label
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
			className: "font-medium mt-0.5 break-words",
			children: value
		})]
	});
}
/**
* Per-grade quantity, share, value and average price per piece.
*
* Quantity and share alone cannot tell you why a bale underperformed: a weak
* GP with a normal A-grade share is a pricing problem, while a weak GP with a
* low A share is a bale-quality problem with the supplier. The average price
* per grade is what separates the two.
*/
function GradeBreakdown({ v }) {
	const avg = (value, qty) => qty > 0 ? value / qty : 0;
	const share = (qty) => v.totalQty > 0 ? qty / v.totalQty * 100 : 0;
	const fullAQty = v.aQty - v.aReducedQty;
	const fullAValue = v.aValue - v.aReducedValue;
	const rows = [{
		label: "A grade",
		qty: v.aQty,
		value: v.aValue
	}];
	if (v.aReducedQty > 0) rows.push({
		label: "at full price",
		qty: fullAQty,
		value: fullAValue,
		indent: true,
		muted: true
	}, {
		label: "at reduced A price",
		qty: v.aReducedQty,
		value: v.aReducedValue,
		indent: true,
		muted: true
	});
	rows.push({
		label: "B grade",
		qty: v.bQty,
		value: v.bValue
	}, {
		label: "C grade",
		qty: v.cQty,
		value: v.cValue
	});
	return /* @__PURE__ */ (0, import_jsx_runtime.jsx)("div", {
		className: "overflow-x-auto",
		children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("table", {
			className: "w-full text-sm",
			children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)("thead", {
				className: "text-xs text-muted-foreground",
				children: /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("tr", {
					className: "text-left border-b border-border",
					children: [
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
							className: "py-2 pr-3 font-medium",
							children: "Grade"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
							className: "py-2 pr-3 font-medium text-right",
							children: "Qty"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
							className: "py-2 pr-3 font-medium text-right",
							children: "Share"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
							className: "py-2 pr-3 font-medium text-right",
							children: "Value"
						}),
						/* @__PURE__ */ (0, import_jsx_runtime.jsx)("th", {
							className: "py-2 font-medium text-right",
							children: "Avg / piece"
						})
					]
				})
			}), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("tbody", { children: [rows.map((r) => /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("tr", {
				className: `border-b border-border/50 ${r.muted ? "text-muted-foreground" : ""}`,
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsxs)("td", {
						className: `py-2 pr-3 ${r.indent ? "pl-4" : "font-medium"}`,
						children: [r.indent ? "↳ " : "", r.label]
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 pr-3 text-right tabular",
						children: r.qty
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 pr-3 text-right tabular",
						children: r.indent ? "" : `${share(r.qty).toFixed(1)}%`
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 pr-3 text-right tabular",
						children: formatKina(r.value)
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 text-right tabular",
						children: formatKina(avg(r.value, r.qty))
					})
				]
			}, r.label)), /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("tr", {
				className: "font-medium",
				children: [
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 pr-3",
						children: "Total"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 pr-3 text-right tabular",
						children: v.totalQty
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 pr-3 text-right tabular",
						children: "100.0%"
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 pr-3 text-right tabular",
						children: formatKina(v.totalSales)
					}),
					/* @__PURE__ */ (0, import_jsx_runtime.jsx)("td", {
						className: "py-2 text-right tabular",
						children: formatKina(avg(v.totalSales, v.totalQty))
					})
				]
			})] })]
		})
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
function Num({ label, v, set }) {
	return /* @__PURE__ */ (0, import_jsx_runtime.jsxs)("div", {
		className: "space-y-1",
		children: [/* @__PURE__ */ (0, import_jsx_runtime.jsx)(Label, {
			className: "text-xs",
			children: label
		}), /* @__PURE__ */ (0, import_jsx_runtime.jsx)(Input, {
			type: "number",
			step: "0.01",
			value: v,
			onChange: (e) => set(e.target.value)
		})]
	});
}
//#endregion
export { BaleDetailPage as component };
