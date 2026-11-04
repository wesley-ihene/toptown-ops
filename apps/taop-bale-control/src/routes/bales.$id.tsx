import { createFileRoute, Link } from "@tanstack/react-router";
import { Copy } from "lucide-react";
import { useCallback, useEffect, useState } from "react";
import { toast } from "sonner";
import { PageHelp, RECHECK_STEPS, RECHECK_WARNING } from "@/components/taop/page-help";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { DecisionBadge, GpBadge, StatusBadge } from "@/components/taop/status-badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";
import { formatKina } from "@/lib/taop/gp";
import {
  approveBale,
  getBale,
  releaseBale,
  submitRecheck,
} from "@/lib/taop/server";
import {
  DECISIONS,
  DECISION_LABELS,
  RELEASE_TYPES,
  RELEASE_TYPE_LABELS,
  type Decision,
  type ReleaseType,
} from "@/lib/taop/types";

export const Route = createFileRoute("/bales/$id")({
  component: BaleDetailPage,
});

function BaleDetailPage() {
  return (
    <AuthGate>
      <AppShell>
        <BaleDetailBody />
      </AppShell>
    </AuthGate>
  );
}

function BaleDetailBody() {
  const { id } = Route.useParams();
  const [data, setData] = useState<Awaited<ReturnType<typeof getBale>> | null>(null);
  const [err, setErr] = useState<string | null>(null);

  const reload = useCallback(() => {
    getBale({ data: { id: Number(id) } })
      .then(setData)
      .catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
  }, [id]);

  useEffect(() => {
    reload();
  }, [reload]);

  if (err) return <p className="text-sm text-danger">{err}</p>;
  if (!data) return <p className="text-sm text-muted-foreground animate-pulse">Loading bale…</p>;

  const { bale, versions, releases, whatsapp } = data;
  const current = versions.find((v) => v.version === bale.currentVersion) ?? versions[versions.length - 1];

  return (
    <div className="space-y-6">
      <div>
        <Button variant="ghost" size="sm" asChild className="mb-2 -ml-2">
          <Link to="/bales">Back to bales</Link>
        </Button>
        <div className="flex flex-col sm:flex-row sm:items-start justify-between gap-3">
          <div>
            <h1 className="text-xl font-semibold">
              Bale #{bale.baleNumber} · {bale.itemCode}
              {bale.description ? ` – ${bale.description}` : ""}
            </h1>
            <p className="text-sm text-muted-foreground mt-1">
              {bale.branch} · {bale.processDate} · Pricer {bale.pricerName}
            </p>
            <div className="flex flex-wrap gap-2 mt-2">
              <StatusBadge status={bale.status} />
              {current && <DecisionBadge decision={current.decision} />}
              {current && <GpBadge gpPct={current.gpPct} />}
              {bale.isQualityException && (
                <span className="text-xs text-warning border border-warning/30 rounded-md px-2 py-0.5">
                  Quality exception (excluded from normal GP performance)
                </span>
              )}
            </div>
          </div>
        </div>
      </div>

      <div className="grid sm:grid-cols-2 lg:grid-cols-4 gap-3 text-sm">
        <Meta label="Invoice" value={bale.invoiceNumber} />
        <Meta label="Shipment" value={bale.shipmentRef ?? "—"} />
        <Meta label="Supplier" value={`${bale.supplierName} (${bale.supplierCode})`} />
        <Meta
          label="Cost effective"
          value={
            data.canSeeCost && bale.unitCost != null
              ? `${formatKina(bale.unitCost)}/kg · ${bale.costEffectiveDate}`
              : bale.costEffectiveDate
          }
        />
      </div>

      {current && (
        <Card>
          <CardHeader>
            <CardTitle>Current version v{current.version}</CardTitle>
            <CardDescription>
              Totals from this version only — summaries must not double-count
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-4">
            <div className="grid grid-cols-2 sm:grid-cols-4 gap-3 text-sm">
              <Stat label="Total qty" value={String(current.totalQty)} />
              <Stat label="Sales" value={formatKina(current.totalSales)} />
              {"costTotal" in current && current.costTotal != null && (
                <Stat label="Cost" value={formatKina(current.costTotal as number)} />
              )}
              {"gpAmount" in current && current.gpAmount != null && (
                <Stat label="GP" value={formatKina(current.gpAmount as number)} />
              )}
              <Stat label="Weight" value={`${bale.weightKg} kg`} />
              <Stat label="GP%" value={`${current.gpPct.toFixed(2)}%`} />
            </div>
            <GradeBreakdown v={current} />
          </CardContent>
        </Card>
      )}

      <Card>
        <CardHeader className="flex-row items-center justify-between space-y-0">
          <div>
            <CardTitle>WhatsApp message</CardTitle>
            <CardDescription>
              Branch, date, decision, sales, GP% and the action. No supplier cost or GP amount —
              but sales and GP% together do imply cost, so share with supervisors and above.
            </CardDescription>
          </div>
          <Button
            variant="secondary"
            size="sm"
            onClick={async () => {
              await navigator.clipboard.writeText(whatsapp);
              toast.success("Copied");
            }}
          >
            <Copy className="h-4 w-4" />
            Copy
          </Button>
        </CardHeader>
        <CardContent>
          <pre className="whitespace-pre-wrap rounded-lg bg-muted/50 border border-border p-4 text-sm font-mono">
            {whatsapp}
          </pre>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Version history (audit)</CardTitle>
          <CardDescription>Original submissions are never overwritten or deleted</CardDescription>
        </CardHeader>
        <CardContent className="space-y-3">
          {[...versions].reverse().map((v) => (
            <div key={v.id} className="rounded-lg border border-border p-3 text-sm">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div className="font-medium">
                  Version {v.version}
                  {v.isLatestApproved && (
                    <span className="ml-2 text-xs text-success">latest approved</span>
                  )}
                  {v.version === bale.currentVersion && (
                    <span className="ml-2 text-xs text-primary">current</span>
                  )}
                </div>
                <GpBadge gpPct={v.gpPct} />
              </div>
              <div className="text-xs text-muted-foreground mt-1">
                Submitted by {v.submittedBy} · {new Date(v.submittedAt).toLocaleString()}
                {v.approvedBy && ` · Approved by ${v.approvedBy}`}
              </div>
              <div className="mt-2 flex flex-wrap gap-2">
                <DecisionBadge decision={v.decision ?? v.suggestedDecision} />
              </div>
              <div className="mt-2 text-xs tabular text-muted-foreground">
                Sales {formatKina(v.totalSales)}
                {"costTotal" in v && v.costTotal != null
                  ? ` · Cost ${formatKina(v.costTotal as number)}`
                  : ""}
                {v.gradeSchema === "cream_abcd_v2" ? " · Cream/A/B/C/D " : " · A/B/C "}
                {v.gradeSchema === "cream_abcd_v2" ? `${v.creamQty}/${v.aQty}/${v.bQty}/${v.cQty}/${v.dQty}` : `${v.aQty}/${v.bQty}/${v.cQty}`}
                {v.gradeSchema !== "cream_abcd_v2" && ` · reduced A ${v.aReducedQty}`}
              </div>
              {v.overrideReason && (
                <div className="mt-2 text-xs text-warning">Override reason: {v.overrideReason}</div>
              )}
              {v.notes && <div className="mt-1 text-xs">{v.notes}</div>}
            </div>
          ))}
        </CardContent>
      </Card>

      {data.canRecheck && (
        <PageHelp
          title="How to recheck this bale"
          steps={RECHECK_STEPS}
          warning={RECHECK_WARNING}
        />
      )}

      {data.canRecheck && bale.status === "hold" && (
        <RecheckForm
          baleId={bale.id}
          current={current}
          onDone={reload}
        />
      )}

      {data.canApprove && (bale.status === "hold" || bale.status === "submitted") && (
        <ApproveForm baleId={bale.id} current={current} onDone={reload} />
      )}

      {data.canApprove && bale.status === "approved" && (
        <ReleaseForm baleId={bale.id} branch={bale.branch} onDone={reload} />
      )}

      {releases.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle>Release to rail</CardTitle>
          </CardHeader>
          <CardContent className="space-y-2 text-sm">
            {releases.map((r) => (
              <div key={r.id} className="rounded-lg border border-border p-3">
                <div className="font-medium">{r.releaseType} · {new Date(r.releasedAt).toLocaleString()}</div>
                <div className="text-xs text-muted-foreground mt-1">
                  By {r.approvedBy} · Qty {r.quantity} · Sales {formatKina(r.salesValue)}
                </div>
                <div className="text-xs mt-1">
                  Rail: {r.railAllocation ?? "—"} · Store: {r.storeAllocation ?? "—"}
                </div>
              </div>
            ))}
          </CardContent>
        </Card>
      )}
    </div>
  );
}

function RecheckForm({
  baleId,
  current,
  onDone,
}: {
  baleId: number;
  current?: {
    gradeSchema: string | null;
    creamQty: number | null;
    creamValue: number | null;
    dQty: number | null;
    aQty: number;
    aValue: number;
    bQty: number;
    bValue: number;
    cQty: number;
    cValue: number;
  };
  onDone: () => void;
}) {
  const [aQty, setAQty] = useState(String(current?.aQty ?? 0));
  const [aValue, setAValue] = useState(String(current?.aValue ?? 0));
  const [creamQty, setCreamQty] = useState(current?.creamQty == null ? "" : String(current.creamQty));
  const [creamValue, setCreamValue] = useState(current?.creamValue == null ? "" : String(current.creamValue));
  const [bQty, setBQty] = useState(String(current?.bQty ?? 0));
  const [bValue, setBValue] = useState(String(current?.bValue ?? 0));
  const [cQty, setCQty] = useState(String(current?.cQty ?? 0));
  const [cValue, setCValue] = useState(String(current?.cValue ?? 0));
  const [dQty, setDQty] = useState(current?.dQty == null ? "" : String(current.dQty));
  const [notes, setNotes] = useState("");
  const [saving, setSaving] = useState(false);

  async function submit(e: React.FormEvent) {
    e.preventDefault();
    if (dQty === "") {
      toast.error("Enter the D quantity. If there is no damage, enter 0 — not blank.");
      return;
    }
    setSaving(true);
    try {
      const res = await submitRecheck({
        data: {
          baleId,
          creamQty: Number(creamQty),
          creamValue: Number(creamValue),
          dQty: Number(dQty),
          aQty: Number(aQty),
          aValue: Number(aValue),
          bQty: Number(bQty),
          bValue: Number(bValue),
          cQty: Number(cQty),
          cValue: Number(cValue),
          notes,
        },
      });
      toast.success(`Recheck v${res.version} saved · GP ${res.gpPct.toFixed(2)}%`);
      onDone();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed");
    } finally {
      setSaving(false);
    }
  }

  return (
    <Card className="border-warning/40">
      <CardHeader>
        <CardTitle>Supervisor recheck</CardTitle>
        <CardDescription>Creates a new version — original remains in the audit trail</CardDescription>
      </CardHeader>
      <CardContent>
        <form onSubmit={submit} className="space-y-3">
          <div className="grid sm:grid-cols-3 gap-2">
            <Num label="Cream qty" v={creamQty} set={setCreamQty} />
            <Num label="Cream value" v={creamValue} set={setCreamValue} />
            <div />
            <Num label="A qty" v={aQty} set={setAQty} carriedFraction={current?.gradeSchema !== "cream_abcd_v2" && !Number.isInteger(current?.aQty)} />
            <Num label="A value" v={aValue} set={setAValue} carriedFraction={current?.gradeSchema !== "cream_abcd_v2" && !Number.isInteger(current?.aValue)} />
            <div />
            <Num label="B qty" v={bQty} set={setBQty} carriedFraction={current?.gradeSchema !== "cream_abcd_v2" && !Number.isInteger(current?.bQty)} />
            <Num label="B value" v={bValue} set={setBValue} carriedFraction={current?.gradeSchema !== "cream_abcd_v2" && !Number.isInteger(current?.bValue)} />
            <div />
            <Num label="C qty" v={cQty} set={setCQty} carriedFraction={current?.gradeSchema !== "cream_abcd_v2" && !Number.isInteger(current?.cQty)} />
            <Num label="C value" v={cValue} set={setCValue} carriedFraction={current?.gradeSchema !== "cream_abcd_v2" && !Number.isInteger(current?.cValue)} />
            <div />
            <Num label="D qty" v={dQty} set={setDQty} />
          </div>
          <div className="space-y-1.5">
            <Label>Recheck notes</Label>
            <Textarea value={notes} onChange={(e) => setNotes(e.target.value)} />
          </div>
          <Button type="submit" disabled={saving}>
            {saving ? "Saving…" : "Submit revised version"}
          </Button>
        </form>
      </CardContent>
    </Card>
  );
}

function ApproveForm({
  baleId,
  current,
  onDone,
}: {
  baleId: number;
  current?: { suggestedDecision: string };
  onDone: () => void;
}) {
  const [decision, setDecision] = useState<Decision>(
    (current?.suggestedDecision as Decision) || "HOLD_RECHECK_PRICING",
  );
  const [releaseType, setReleaseType] = useState<ReleaseType>("normal");
  const [overrideReason, setOverrideReason] = useState("");
  const [notes, setNotes] = useState("");
  const [saving, setSaving] = useState(false);

  async function submit(e: React.FormEvent) {
    e.preventDefault();
    setSaving(true);
    try {
      await approveBale({
        data: {
          baleId,
          decision,
          releaseType:
            decision === "RELEASE_APPROVED" || decision === "RELEASE_APPROVED_WITH_CONTROL"
              ? releaseType
              : undefined,
          overrideReason: overrideReason || undefined,
          notes: notes || undefined,
        },
      });
      toast.success("Decision recorded");
      onDone();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed");
    } finally {
      setSaving(false);
    }
  }

  const isOverride = current && decision !== current.suggestedDecision;

  return (
    <Card className="border-primary/40">
      <CardHeader>
        <CardTitle>Management decision</CardTitle>
        <CardDescription>
          Suggested: {current ? DECISION_LABELS[current.suggestedDecision as Decision] : "—"}
          . Override requires a reason.
        </CardDescription>
      </CardHeader>
      <CardContent>
        <form onSubmit={submit} className="space-y-3">
          <div className="space-y-1.5">
            <Label>Decision</Label>
            <Select value={decision} onChange={(e) => setDecision(e.target.value as Decision)}>
              {DECISIONS.map((d) => (
                <option key={d} value={d}>
                  {DECISION_LABELS[d]}
                </option>
              ))}
            </Select>
          </div>
          {(decision === "RELEASE_APPROVED" || decision === "RELEASE_APPROVED_WITH_CONTROL") && (
            <div className="space-y-1.5">
              <Label>Release type</Label>
              <Select value={releaseType} onChange={(e) => setReleaseType(e.target.value as ReleaseType)}>
                {RELEASE_TYPES.map((t) => (
                  <option key={t} value={t}>
                    {RELEASE_TYPE_LABELS[t]}
                  </option>
                ))}
              </Select>
            </div>
          )}
          {isOverride && (
            <div className="space-y-1.5">
              <Label>Override reason (required)</Label>
              <Textarea
                value={overrideReason}
                onChange={(e) => setOverrideReason(e.target.value)}
                required
              />
            </div>
          )}
          <div className="space-y-1.5">
            <Label>Notes</Label>
            <Textarea value={notes} onChange={(e) => setNotes(e.target.value)} />
          </div>
          <Button type="submit" disabled={saving}>
            {saving ? "Saving…" : "Record decision"}
          </Button>
        </form>
      </CardContent>
    </Card>
  );
}

function ReleaseForm({
  baleId,
  branch,
  onDone,
}: {
  baleId: number;
  branch: string;
  onDone: () => void;
}) {
  const [rail, setRail] = useState("Rail A");
  const [store, setStore] = useState(branch);
  const [saving, setSaving] = useState(false);

  async function submit(e: React.FormEvent) {
    e.preventDefault();
    setSaving(true);
    try {
      await releaseBale({
        data: { baleId, railAllocation: rail, storeAllocation: store },
      });
      toast.success("Released to rail");
      onDone();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed");
    } finally {
      setSaving(false);
    }
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle>Release to rail</CardTitle>
        <CardDescription>Only available after management approval</CardDescription>
      </CardHeader>
      <CardContent>
        <form onSubmit={submit} className="space-y-3 max-w-md">
          <div className="space-y-1.5">
            <Label>Rail allocation</Label>
            <Input value={rail} onChange={(e) => setRail(e.target.value)} />
          </div>
          <div className="space-y-1.5">
            <Label>Store allocation</Label>
            <Input value={store} onChange={(e) => setStore(e.target.value)} />
          </div>
          <Button type="submit" disabled={saving}>
            {saving ? "Releasing…" : "Confirm release"}
          </Button>
        </form>
      </CardContent>
    </Card>
  );
}

function Meta({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-lg border border-border bg-card px-3 py-2.5">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="font-medium mt-0.5 break-words">{value}</div>
    </div>
  );
}

/**
 * Per-grade quantity, share, value and average price per piece.
 *
 * Quantity and share alone cannot tell you why a bale underperformed: a weak
 * GP with a normal A-grade share is a pricing problem, while a weak GP with a
 * low A share is a bale-quality problem with the supplier. The average price
 * per grade is what separates the two.
 */
function GradeBreakdown({
  v,
}: {
  v: {
    gradeSchema: string | null;
    creamQty: number | null;
    creamValue: number | null;
    dQty: number | null;
    aQty: number;
    aValue: number;
    aReducedQty: number;
    aReducedValue: number;
    bQty: number;
    bValue: number;
    cQty: number;
    cValue: number;
    totalQty: number;
    totalSales: number;
  };
}) {
  const avg = (value: number, qty: number) => (qty > 0 ? value / qty : 0);
  const share = (qty: number) => (v.totalQty > 0 ? (qty / v.totalQty) * 100 : 0);

  const fullAQty = v.aQty - v.aReducedQty;
  const fullAValue = v.aValue - v.aReducedValue;

  const rows: Array<{
    label: string;
    qty: number;
    value: number | null;
    indent?: boolean;
    muted?: boolean;
  }> = [];

  if (v.gradeSchema === "cream_abcd_v2") {
    rows.push({ label: "Cream", qty: v.creamQty ?? 0, value: v.creamValue ?? 0 });
  }
  rows.push({ label: "A grade", qty: v.aQty, value: v.aValue });

  // Reduced A stays inside the A totals (management direction, 26 July 2026),
  // so it is shown as a breakdown of the row above, never as a fourth grade.
  if (v.gradeSchema !== "cream_abcd_v2") {
    rows.push(
      { label: "at full price", qty: fullAQty, value: fullAValue, indent: true, muted: true },
      {
        label: "at reduced A price",
        qty: v.aReducedQty,
        value: v.aReducedValue,
        indent: true,
        muted: true,
      },
    );
  }
  rows.push(
    { label: "B grade", qty: v.bQty, value: v.bValue },
    { label: "C grade", qty: v.cQty, value: v.cValue },
  );
  if (v.gradeSchema === "cream_abcd_v2") {
    rows.push({ label: "D grade", qty: v.dQty ?? 0, value: null });
  }

  return (
    <div className="overflow-x-auto">
      <table className="w-full text-sm">
        <thead className="text-xs text-muted-foreground">
          <tr className="text-left border-b border-border">
            <th className="py-2 pr-3 font-medium">Grade</th>
            <th className="py-2 pr-3 font-medium text-right">Qty</th>
            <th className="py-2 pr-3 font-medium text-right">Share</th>
            <th className="py-2 pr-3 font-medium text-right">Value</th>
            <th className="py-2 font-medium text-right">Avg / piece</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((r) => (
            <tr
              key={r.label}
              className={`border-b border-border/50 ${r.muted ? "text-muted-foreground" : ""}`}
            >
              <td className={`py-2 pr-3 ${r.indent ? "pl-4" : "font-medium"}`}>
                {r.indent ? "↳ " : ""}
                {r.label}
              </td>
              <td className="py-2 pr-3 text-right tabular">{r.qty}</td>
              <td className="py-2 pr-3 text-right tabular">
                {r.indent || r.value == null ? "" : `${share(r.qty).toFixed(1)}%`}
              </td>
              <td className="py-2 pr-3 text-right tabular">{r.value == null ? "—" : formatKina(r.value)}</td>
              <td className="py-2 text-right tabular">{r.value == null ? "—" : formatKina(avg(r.value, r.qty))}</td>
            </tr>
          ))}
          <tr className="font-medium">
            <td className="py-2 pr-3">Priced total</td>
            <td className="py-2 pr-3 text-right tabular">{v.totalQty}</td>
            <td className="py-2 pr-3 text-right tabular">100.0%</td>
            <td className="py-2 pr-3 text-right tabular">{formatKina(v.totalSales)}</td>
            <td className="py-2 text-right tabular">
              {formatKina(avg(v.totalSales, v.totalQty))}
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  );
}

function Stat({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-lg bg-muted/40 px-3 py-2">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="font-medium tabular mt-0.5">{value}</div>
    </div>
  );
}

function Num({ label, v, set, carriedFraction = false }: { label: string; v: string; set: (s: string) => void; carriedFraction?: boolean }) {
  return (
    <div className="space-y-1">
      <Label className="text-xs">{label}</Label>
      <Input type="number" step={carriedFraction ? "any" : "1"} min="0" required value={v} onChange={(e) => set(e.target.value)} />
    </div>
  );
}
