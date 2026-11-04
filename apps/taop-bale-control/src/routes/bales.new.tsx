import { createFileRoute, useNavigate } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { toast } from "sonner";
import { PageHelp, PROCESS_BALE_STEPS, PROCESS_BALE_WARNING } from "@/components/taop/page-help";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { DecisionBadge, GpBadge } from "@/components/taop/status-badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";
import { formatKina } from "@/lib/taop/gp";
import {
  createBale,
  listPricers,
  previewGp,
} from "@/lib/taop/server";
import { listPricingOptions, nextBaleNumber } from "@/lib/taop/stock";
import { BRANCHES } from "@/lib/taop/types";

type PricingOption = Awaited<ReturnType<typeof listPricingOptions>>[number];

export const Route = createFileRoute("/bales/new")({
  component: BaleNewPage,
});

function BaleNewPage() {
  return (
    <AuthGate>
      <AppShell>
        <BaleNewBody />
      </AppShell>
    </AuthGate>
  );
}

function BaleNewBody() {
  const navigate = useNavigate();
  const [baleNumber, setBaleNumber] = useState("");
  const [branch, setBranch] = useState<string>(BRANCHES[0]);
  const [processDate, setProcessDate] = useState(new Date().toISOString().slice(0, 10));
  const [itemCode, setItemCode] = useState("");
  const [weightKg, setWeightKg] = useState("");
  const [invoiceLineId, setInvoiceLineId] = useState("");
  const [options, setOptions] = useState<PricingOption[]>([]);
  const [pricers, setPricers] = useState<string[]>([]);
  const [doneToday, setDoneToday] = useState(0);
  const [aQty, setAQty] = useState("0");
  const [aValue, setAValue] = useState("0");
  const [creamQty, setCreamQty] = useState("");
  const [creamValue, setCreamValue] = useState("");
  const [bQty, setBQty] = useState("0");
  const [bValue, setBValue] = useState("0");
  const [cQty, setCQty] = useState("0");
  const [cValue, setCValue] = useState("0");
  const [dQty, setDQty] = useState("");
  const [qualityNotes, setQualityNotes] = useState("");
  const [pricerName, setPricerName] = useState("");
  const [photoNote, setPhotoNote] = useState("");
  const [quality, setQuality] = useState(false);
  const [preview, setPreview] = useState<Awaited<ReturnType<typeof previewGp>> | null>(null);
  const [saving, setSaving] = useState(false);

  // Pricers are filtered to the shop selected above, so a clerk is not
  // scrolling past every other branch's staff to find their own name.
  useEffect(() => {
    listPricers({ data: { branch } })
      .then((names) => {
        setPricers(names);
        // Clear a name that does not work at the newly selected shop.
        setPricerName((cur) => (cur && !names.includes(cur) ? "" : cur));
      })
      .catch(() => setPricers([]));
  }, [branch]);

  // What can be priced at this shop. Re-reads on branch change, and clears any
  // item already chosen — stock at Malaita is not stock at 5th Street, and a
  // stale selection is exactly how a bale gets booked to the wrong shop.
  useEffect(() => {
    listPricingOptions({ data: { branch } })
      .then(setOptions)
      .catch(() => setOptions([]));
    setItemCode("");
    setWeightKg("");
    setInvoiceLineId("");
  }, [branch]);

  // Bale numbers restart each day at each shop, so the next number depends on
  // both. Suggested, not forced — a clerk catching up on yesterday's bales can
  // still type over it.
  useEffect(() => {
    if (!branch || !processDate) return;
    nextBaleNumber({ data: { branch, processDate } })
      .then((r) => {
        setBaleNumber(r.next);
        setDoneToday(r.usedToday);
      })
      .catch(() => undefined);
  }, [branch, processDate]);

  const selectedOption = options.find((o) => String(o.invoiceLineId) === invoiceLineId) ?? null;
  const piecesPriced = [creamQty, aQty, bQty, cQty].reduce((sum, qty) => sum + (Number(qty) || 0), 0);
  const piecesOpened = dQty === "" ? null : piecesPriced + Number(dQty);

  function chooseOption(lineId: string) {
    const opt = options.find((o) => String(o.invoiceLineId) === lineId);
    if (!opt) {
      setInvoiceLineId("");
      return;
    }
    setInvoiceLineId(lineId);
    setItemCode(opt.itemCode);
    if (opt.baleWeightKg != null) setWeightKg(String(opt.baleWeightKg));
  }

  useEffect(() => {
    if (!invoiceLineId || !weightKg || creamQty === "" || creamValue === "") {
      setPreview(null);
      return;
    }
    const t = setTimeout(() => {
      previewGp({
        data: {
          invoiceLineId: Number(invoiceLineId),
          weightKg: Number(weightKg),
          creamQty: Number(creamQty),
          creamValue: Number(creamValue),
          aQty: Number(aQty) || 0,
          aValue: Number(aValue) || 0,
          bQty: Number(bQty) || 0,
          bValue: Number(bValue) || 0,
          cQty: Number(cQty) || 0,
          cValue: Number(cValue) || 0,
          itemCode,
          isQualityException: quality,
        },
      })
        .then(setPreview)
        .catch(() => setPreview(null));
    }, 250);
    return () => clearTimeout(t);
  }, [invoiceLineId, weightKg, creamQty, creamValue, aQty, aValue, bQty, bValue, cQty, cValue, itemCode, quality]);

  async function onSubmit(e: React.FormEvent) {
    e.preventDefault();
    if (dQty === "") {
      toast.error("Enter the D quantity. If there is no damage, enter 0 — not blank.");
      return;
    }
    if (!invoiceLineId) {
      toast.error("Select the invoice cost line for this shipment. Never assume a cost.");
      return;
    }
    setSaving(true);
    try {
      const res = await createBale({
        data: {
          baleNumber,
          branch,
          processDate,
          itemCode,
          weightKg: Number(weightKg),
          invoiceLineId: Number(invoiceLineId),
          aQty: Number(aQty) || 0,
          aValue: Number(aValue) || 0,
          creamQty: Number(creamQty),
          creamValue: Number(creamValue),
          bQty: Number(bQty) || 0,
          bValue: Number(bValue) || 0,
          cQty: Number(cQty) || 0,
          cValue: Number(cValue) || 0,
          dQty: Number(dQty),
          qualityNotes,
          pricerName,
          photoNote,
          isQualityException: quality,
        },
      });
      toast.success(`Bale submitted · ${res.status} · GP ${res.gpPct.toFixed(2)}%`);
      navigate({ to: "/bales/$id", params: { id: String(res.id) } });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Submit failed");
    } finally {
      setSaving(false);
    }
  }

  return (
    <form onSubmit={onSubmit} className="space-y-6 max-w-3xl">
      <div>
        <h1 className="text-xl font-semibold">Bale processing</h1>
        <p className="text-sm text-muted-foreground mt-1">
          Link every bale to a specific invoice cost. System auto-holds below-target GP for recheck.
        </p>
      </div>

      <PageHelp steps={PROCESS_BALE_STEPS} warning={PROCESS_BALE_WARNING} />

      <Card>
        <CardHeader>
          <CardTitle>Identity</CardTitle>
        </CardHeader>
        <CardContent className="grid sm:grid-cols-2 gap-3">
          <Field label="Branch">
            <Select value={branch} onChange={(e) => setBranch(e.target.value)}>
              {BRANCHES.map((b) => (
                <option key={b} value={b}>
                  {b}
                </option>
              ))}
            </Select>
          </Field>
          <Field label="Date">
            <Input type="date" value={processDate} onChange={(e) => setProcessDate(e.target.value)} required />
          </Field>
          <div className="space-y-1.5">
            <Label>Bale number</Label>
            <Input
              value={baleNumber}
              onChange={(e) => setBaleNumber(e.target.value)}
              required
              placeholder="e.g. 07"
            />
            <p className="text-xs text-muted-foreground">
              {doneToday === 0
                ? "First bale of the day at this shop."
                : `${doneToday} already done here today — this is the next in sequence.`}
            </p>
          </div>
          <div className="sm:col-span-2 space-y-1.5">
            <Label>Item to price (required)</Label>
            <Select value={invoiceLineId} onChange={(e) => chooseOption(e.target.value)} required>
              <option value="">
                {options.length ? "Select the item…" : "No invoices registered yet"}
              </option>
              {options.map((o) => (
                <option key={o.invoiceLineId} value={o.invoiceLineId}>
                  {o.itemCode}
                  {o.description ? ` — ${o.description}` : ""}
                  {o.baleWeightKg != null ? ` · ${o.baleWeightKg} kg` : ""}
                  {` · inv ${o.invoiceNumber}`}
                  {o.unitsAvailable > 0
                    ? ` · ${o.unitsAvailable} in stock here`
                    : " · none in stock here"}
                </option>
              ))}
            </Select>
            <p className="text-xs text-muted-foreground">
              Sets the item code, bale weight and invoice cost together. Stock waiting at this
              shop is listed first. Prices change between invoices — the shipment matters.
            </p>
            {selectedOption && (
              <div
                className={`rounded-md border px-3 py-2 text-xs ${
                  selectedOption.unitsAvailable > 0
                    ? "border-border bg-muted/30 text-muted-foreground"
                    : "border-warning/40 bg-warning/5 text-warning"
                }`}
              >
                {selectedOption.supplierName} invoice {selectedOption.invoiceNumber} ·{" "}
                {formatKina(selectedOption.unitCost)}/kg from {selectedOption.effectiveDate}
                {selectedOption.unitsAvailable === 0 && (
                  <> · no stock recorded at {branch} — pricing will proceed with zero freight.</>
                )}
              </div>
            )}
          </div>
          <Field label="Item code">
            <Input
              value={itemCode}
              onChange={(e) => setItemCode(e.target.value.toUpperCase())}
              required
              readOnly={!!selectedOption}
            />
          </Field>
          <Field label="Weight (kg)">
            <Input type="number" step="0.001" value={weightKg} onChange={(e) => setWeightKg(e.target.value)} required />
          </Field>
          <div className="sm:col-span-2 space-y-1.5">
            <Label>Pricer</Label>
            <Select value={pricerName} onChange={(e) => setPricerName(e.target.value)} required>
              <option value="">
                {pricers.length ? "Select who priced this bale…" : "No staff found"}
              </option>
              {pricers.map((p) => (
                <option key={p} value={p}>
                  {p}
                </option>
              ))}
            </Select>
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Grades</CardTitle>
          <CardDescription>Sort every piece before pricing. Enter quantity and total value in whole kina for Cream, A, B and C. D takes a quantity only.</CardDescription>
        </CardHeader>
        <CardContent className="space-y-3">
          <GradeRow label="Cream" description="Premium: new or near-new, branded, high value." qty={creamQty} value={creamValue} onQty={setCreamQty} onValue={setCreamValue} />
          <GradeRow label="A-grade" description="A = new, branded, top grade. If it is only good, it is B." qty={aQty} value={aValue} onQty={setAQty} onValue={setAValue} />
          <GradeRow label="B-grade" description="Good, wearable, no defects; below A standard." qty={bQty} value={bValue} onQty={setBQty} onValue={setBValue} />
          <GradeRow label="C-grade" description="Wearable with small faults, fading or older style." qty={cQty} value={cValue} onQty={setCQty} onValue={setCValue} />
          <GradeRow label="D-grade" description="Damaged: no price, no rail. Keep in the pricing room for the CEO's rag or bundle decision. Enter 0 if none." qty={dQty} onQty={setDQty} />
          <div className="grid grid-cols-2 gap-2 pt-2" aria-live="polite">
            <Stat label="Pieces priced" value={String(piecesPriced)} />
            <Stat label="Pieces opened" value={piecesOpened == null ? "Enter D count" : String(piecesOpened)} />
          </div>
          <p className="text-xs text-muted-foreground">Pieces opened minus pieces priced must equal the D count. Check your grade counts before submitting.</p>
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Quality & notes</CardTitle>
        </CardHeader>
        <CardContent className="space-y-3">
          <label className="flex items-center gap-2 text-sm min-h-11">
            <input
              type="checkbox"
              checked={quality}
              onChange={(e) => setQuality(e.target.checked)}
              className="h-4 w-4"
            />
            Poor-quality / disputed stock (exception path)
          </label>
          <p className="text-xs text-muted-foreground">If a lot of this bale was damaged, enter the count as D-grade above as well. The D count is the evidence; this tick is the decision.</p>
          <Field label="Quality notes">
            <Textarea value={qualityNotes} onChange={(e) => setQualityNotes(e.target.value)} />
          </Field>
          <Field label="Photo reference (where quality disputed)">
            <Input
              value={photoNote}
              onChange={(e) => setPhotoNote(e.target.value)}
              placeholder="e.g. photo folder BALE-07-WAIGANI"
            />
          </Field>
        </CardContent>
      </Card>

      {preview && (
        <Card className="border-primary/30">
          <CardHeader>
            <CardTitle>Live GP calculation</CardTitle>
            <CardDescription>{preview.message}</CardDescription>
          </CardHeader>
          <CardContent className="grid grid-cols-2 sm:grid-cols-4 gap-3 text-sm">
            <Stat label="Total qty" value={String(preview.totalQty)} />
            <Stat label="Sales" value={formatKina(preview.totalSales)} />
            {preview.costTotal != null && <Stat label="Cost" value={formatKina(preview.costTotal)} />}
            {preview.gpAmount != null && <Stat label="GP amount" value={formatKina(preview.gpAmount)} />}
            <div className="col-span-2 sm:col-span-4 flex flex-wrap items-center gap-2">
              <span className="text-muted-foreground text-xs">GP%</span>
              <GpBadge gpPct={preview.gpPct} />
              <DecisionBadge decision={preview.suggestedDecision} />
              <span className="text-xs text-muted-foreground">
                A {preview.aPct.toFixed(1)}% · B {preview.bPct.toFixed(1)}% · C {preview.cPct.toFixed(1)}%
              </span>
            </div>
          </CardContent>
        </Card>
      )}

      <Button type="submit" disabled={saving} className="w-full sm:w-auto">
        {saving ? "Submitting…" : "Submit bale report"}
      </Button>
    </form>
  );
}

function Field({ label, children }: { label: string; children: React.ReactNode }) {
  return (
    <div className="space-y-1.5">
      <Label>{label}</Label>
      {children}
    </div>
  );
}

function GradeRow({
  label,
  description,
  qty,
  value,
  onQty,
  onValue,
}: {
  label: string;
  description: string;
  qty: string;
  value?: string;
  onQty: (v: string) => void;
  onValue?: (v: string) => void;
}) {
  return (
    <div className="grid grid-cols-3 gap-2 items-end">
      <div className="pb-2">
        <div className="text-sm font-medium">{label}</div>
        <p className="text-xs text-muted-foreground">{description}</p>
      </div>
      <div className="space-y-1">
        <Label className="text-xs">Qty</Label>
        <Input type="number" step="1" min="0" required value={qty} onChange={(e) => onQty(e.target.value)} />
      </div>
      {onValue && <div className="space-y-1">
        <Label className="text-xs">Value (K)</Label>
        <Input type="number" step="1" min="0" required value={value} onChange={(e) => onValue(e.target.value)} />
      </div>}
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
