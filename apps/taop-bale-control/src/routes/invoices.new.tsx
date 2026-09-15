import { createFileRoute, useNavigate } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { toast } from "sonner";
import { PageHelp, INVOICE_STEPS, INVOICE_WARNING } from "@/components/taop/page-help";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { Textarea } from "@/components/ui/textarea";
import { createInvoice, createSupplier, listSuppliers } from "@/lib/taop/server";
import { listCentres } from "@/lib/taop/stock";
import { GST_STATUSES } from "@/lib/taop/types";

export const Route = createFileRoute("/invoices/new")({
  component: InvoiceNewPage,
});

type Line = {
  itemCode: string;
  description: string;
  baleWeightKg: string;
  normalPrice: string;
  discountedPrice: string;
  gstStatus: string;
  freightAdjustment: string;
  landedCostAdjustment: string;
  effectiveDate: string;
  notes: string;
  quantityOrdered: string;
  quantitySupplied: string;
  lineTotal: string;
};

const emptyLine = (): Line => ({
  itemCode: "",
  description: "",
  baleWeightKg: "",
  normalPrice: "",
  discountedPrice: "",
  gstStatus: "inclusive",
  freightAdjustment: "0",
  landedCostAdjustment: "0",
  effectiveDate: new Date().toISOString().slice(0, 10),
  notes: "",
  quantityOrdered: "",
  quantitySupplied: "",
  lineTotal: "",
});

function InvoiceNewPage() {
  return (
    <AuthGate>
      <AppShell>
        <InvoiceNewBody />
      </AppShell>
    </AuthGate>
  );
}

/**
 * Shows what the entered per-kg rate actually costs for one bale. This is the
 * guard against the per-bale/per-kg mix-up: entering a whole-bale price makes
 * this figure explode by the bale weight, which is impossible to miss.
 */
function LineCostPreview({ line }: { line: Line }) {
  const weight = Number(line.baleWeightKg);
  const perKg =
    Number(line.discountedPrice || 0) +
    Number(line.freightAdjustment || 0) +
    Number(line.landedCostAdjustment || 0);

  if (!Number.isFinite(weight) || weight <= 0 || !Number.isFinite(perKg) || perKg <= 0) {
    return (
      <p className="sm:col-span-2 text-xs text-muted-foreground">
        Enter bale weight and discounted price to see the cost per bale.
      </p>
    );
  }

  const perBale = perKg * weight;
  // A single bale of used clothing does not cost five figures. If it reads
  // that way, a per-bale price was almost certainly typed into a per-kg field.
  const suspicious = perBale > 10000;

  return (
    <div
      className={`sm:col-span-2 rounded-md px-3 py-2 text-sm ${
        suspicious
          ? "border border-danger/40 bg-danger/5 text-danger"
          : "border border-border bg-muted/30 text-muted-foreground"
      }`}
    >
      <span className="font-medium">
        K{perKg.toFixed(4)}/kg × {weight} kg = K
        {perBale.toLocaleString("en-PG", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}{" "}
        per bale
      </span>
      {suspicious && (
        <span className="block mt-1">
          That is far too high for one bale. Did you enter the whole-bale price instead of the
          price per kg? Divide by {weight}.
        </span>
      )}
    </div>
  );
}

/**
 * Proves the invoice was captured completely: the line totals you typed from
 * the supplier's document must add up to the document total. A mismatch means
 * a line was missed or mistyped, which is far easier to catch here than after
 * bales have been priced against it.
 */
function Reconciliation({
  lines,
  invoiceTotal,
  charges = 0,
}: {
  lines: Line[];
  invoiceTotal: string;
  charges?: number;
}) {
  const entered = lines.reduce((a, l) => a + Number(l.lineTotal || 0), 0);
  const doc = Number(invoiceTotal || 0);
  const bales = lines.reduce((a, l) => a + Number(l.quantitySupplied || 0), 0);
  const weight = lines.reduce(
    (a, l) => a + Number(l.quantitySupplied || 0) * Number(l.baleWeightKg || 0),
    0,
  );

  if (!(doc > 0) && !(entered > 0)) return null;

  const diff = entered - doc;
  const matches = doc > 0 && Math.abs(diff) < 0.01;
  const money = (v: number) =>
    `K${v.toLocaleString("en-PG", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;

  return (
    <div
      className={`rounded-lg border px-4 py-3 text-sm ${
        matches
          ? "border-success/40 bg-success/5 text-success"
          : "border-warning/40 bg-warning/5 text-warning"
      }`}
    >
      <div className="font-medium">
        Lines total {money(entered)}
        {doc > 0 && <> · document total {money(doc)}</>}
        {matches && <> · reconciles</>}
        {!matches && doc > 0 && <> · out by {money(Math.abs(diff))}</>}
      </div>
      {bales > 0 && (
        <div className="mt-1 opacity-90">
          {bales} bale(s), {weight.toLocaleString()} kg to be received into the centre.
        </div>
      )}
      {charges > 0 && (
        <div className="mt-1 opacity-90">
          Landed charges {money(charges)} on top of goods
          {weight > 0 && <> — averaging K{(charges / weight).toFixed(4)} per kg</>}, apportioned
          across the lines and added to bale cost.
        </div>
      )}
      {!matches && doc > 0 && (
        <div className="mt-1 opacity-90">
          Check for a missing line or a mistyped amount before saving.
        </div>
      )}
    </div>
  );
}

function InvoiceNewBody() {
  const navigate = useNavigate();
  const [suppliers, setSuppliers] = useState<Array<{ id: number; name: string; code: string }>>([]);
  const [centres, setCentres] = useState<Array<{ id: number; code: string; name: string }>>([]);
  const [centreId, setCentreId] = useState("");
  const [invoiceTotal, setInvoiceTotal] = useState("");
  const [isImport, setIsImport] = useState(false);
  const [wharfage, setWharfage] = useState("0");
  const [cartage, setCartage] = useState("0");
  const [storage, setStorage] = useState("0");
  const [customsDuty, setCustomsDuty] = useState("0");
  const [otherCharges, setOtherCharges] = useState("0");
  const [chargesNote, setChargesNote] = useState("");
  const [supplierId, setSupplierId] = useState("");
  const [invoiceNumber, setInvoiceNumber] = useState("");
  const [invoiceDate, setInvoiceDate] = useState(new Date().toISOString().slice(0, 10));
  const [shipmentRef, setShipmentRef] = useState("");
  const [containerRef, setContainerRef] = useState("");
  const [evidenceNote, setEvidenceNote] = useState("");
  const [lines, setLines] = useState<Line[]>([emptyLine()]);
  const [saving, setSaving] = useState(false);
  const [showNewSupplier, setShowNewSupplier] = useState(false);
  const [newSupName, setNewSupName] = useState("");
  const [newSupCode, setNewSupCode] = useState("");
  const [newSupNotes, setNewSupNotes] = useState("");
  const [creatingSupplier, setCreatingSupplier] = useState(false);

  useEffect(() => {
    listSuppliers().then(setSuppliers).catch(() => toast.error("Failed to load suppliers"));
    listCentres()
      .then((c) => setCentres(c.map((x) => ({ id: x.id, code: x.code, name: x.name }))))
      .catch(() => toast.error("Failed to load inventory centres"));
  }, []);

  function updateLine(i: number, patch: Partial<Line>) {
    setLines((prev) => prev.map((l, idx) => (idx === i ? { ...l, ...patch } : l)));
  }

  async function onCreateSupplier() {
    if (!newSupName.trim() || !newSupCode.trim()) {
      toast.error("Supplier name and short code are both required");
      return;
    }
    setCreatingSupplier(true);
    try {
      const res = await createSupplier({
        data: {
          name: newSupName,
          code: newSupCode,
          notes: newSupNotes || undefined,
        },
      });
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

  async function onSubmit(e: React.FormEvent) {
    e.preventDefault();
    setSaving(true);
    try {
      const res = await createInvoice({
        data: {
          supplierId: Number(supplierId),
          invoiceNumber,
          invoiceDate,
          shipmentRef,
          containerRef,
          evidenceNote,
          centreId: centreId ? Number(centreId) : undefined,
          invoiceTotal: invoiceTotal ? Number(invoiceTotal) : undefined,
          isImport,
          wharfage: isImport ? Number(wharfage || 0) : 0,
          cartage: isImport ? Number(cartage || 0) : 0,
          storage: isImport ? Number(storage || 0) : 0,
          customsDuty: isImport ? Number(customsDuty || 0) : 0,
          otherCharges: isImport ? Number(otherCharges || 0) : 0,
          chargesNote: isImport ? chargesNote || undefined : undefined,
          lines: lines.map((l) => ({
            itemCode: l.itemCode,
            description: l.description || undefined,
            baleWeightKg: l.baleWeightKg ? Number(l.baleWeightKg) : undefined,
            quantityOrdered: l.quantityOrdered ? Number(l.quantityOrdered) : undefined,
            quantitySupplied: l.quantitySupplied ? Number(l.quantitySupplied) : undefined,
            lineTotal: l.lineTotal ? Number(l.lineTotal) : undefined,
            normalPrice: Number(l.normalPrice),
            discountedPrice: Number(l.discountedPrice),
            gstStatus: l.gstStatus,
            freightAdjustment: Number(l.freightAdjustment || 0),
            landedCostAdjustment: Number(l.landedCostAdjustment || 0),
            effectiveDate: l.effectiveDate,
            notes: l.notes || undefined,
          })),
        },
      });
      toast.success("Invoice registered");
      navigate({ to: "/invoices/$id", params: { id: String(res.id) } });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Save failed");
    } finally {
      setSaving(false);
    }
  }

  return (
    <form onSubmit={onSubmit} className="space-y-6 max-w-3xl">
      <div>
        <h1 className="text-xl font-semibold">Register supplier invoice</h1>
        <p className="text-sm text-muted-foreground mt-1">
          Unit cost = discounted price + freight + landed adjustment. Never leave cost blank.
        </p>
        <p className="text-sm font-medium text-warning mt-2">
          All prices are PER KILOGRAM, not per bale. A K775 bale weighing 45 kg is entered as
          775 ÷ 45 = 17.2222. Check the cost-per-bale figure shown under each line before saving.
        </p>
      </div>

      <PageHelp steps={INVOICE_STEPS} warning={INVOICE_WARNING} />

      <Card>
        <CardHeader>
          <CardTitle>Invoice header</CardTitle>
        </CardHeader>
        <CardContent className="grid sm:grid-cols-2 gap-3">
          <div className="space-y-1.5 sm:col-span-2">
            <div className="flex items-center justify-between gap-2">
              <Label>Supplier</Label>
              <Button
                type="button"
                variant="ghost"
                size="sm"
                onClick={() => setShowNewSupplier((v) => !v)}
              >
                {showNewSupplier ? "Cancel" : "+ New supplier"}
              </Button>
            </div>
            <Select value={supplierId} onChange={(e) => setSupplierId(e.target.value)} required>
              <option value="">
                {suppliers.length === 0
                  ? "No suppliers yet — add one first"
                  : "Select supplier…"}
              </option>
              {suppliers.map((s) => (
                <option key={s.id} value={s.id}>
                  {s.name} ({s.code})
                </option>
              ))}
            </Select>

            {showNewSupplier && (
              <div className="mt-2 rounded-lg border border-border p-3 space-y-3">
                <div className="grid sm:grid-cols-2 gap-3">
                  <div className="space-y-1.5">
                    <Label>Supplier name</Label>
                    <Input
                      value={newSupName}
                      onChange={(e) => setNewSupName(e.target.value)}
                      placeholder="Pacific Bulk Apparel"
                    />
                  </div>
                  <div className="space-y-1.5">
                    <Label>Short code</Label>
                    <Input
                      value={newSupCode}
                      onChange={(e) => setNewSupCode(e.target.value)}
                      placeholder="PBA"
                    />
                  </div>
                </div>
                <div className="space-y-1.5">
                  <Label>Notes (optional)</Label>
                  <Input
                    value={newSupNotes}
                    onChange={(e) => setNewSupNotes(e.target.value)}
                    placeholder="e.g. primary mixed-clothing supplier"
                  />
                </div>
                <Button type="button" size="sm" disabled={creatingSupplier} onClick={onCreateSupplier}>
                  {creatingSupplier ? "Saving…" : "Save supplier"}
                </Button>
              </div>
            )}
          </div>
          <div className="space-y-1.5 sm:col-span-2">
            <Label>Allocate to inventory centre</Label>
            <Select value={centreId} onChange={(e) => setCentreId(e.target.value)} required>
              <option value="">Select centre…</option>
              {centres.map((c) => (
                <option key={c.id} value={c.id}>
                  {c.name}
                </option>
              ))}
            </Select>
            <p className="text-xs text-muted-foreground">
              Stock is received here first, then transferred out to the shops this centre serves.
            </p>
          </div>
          <div className="space-y-1.5">
            <Label>Invoice number</Label>
            <Input value={invoiceNumber} onChange={(e) => setInvoiceNumber(e.target.value)} required />
          </div>
          <div className="space-y-1.5">
            <Label>Invoice date</Label>
            <Input type="date" value={invoiceDate} onChange={(e) => setInvoiceDate(e.target.value)} required />
          </div>
          <div className="space-y-1.5">
            <Label>Shipment ref</Label>
            <Input value={shipmentRef} onChange={(e) => setShipmentRef(e.target.value)} />
          </div>
          <div className="space-y-1.5">
            <Label>Container ref</Label>
            <Input value={containerRef} onChange={(e) => setContainerRef(e.target.value)} />
          </div>
          <div className="space-y-1.5 sm:col-span-2">
            <Label>Invoice total from the document (K)</Label>
            <Input
              type="number"
              step="0.01"
              value={invoiceTotal}
              onChange={(e) => setInvoiceTotal(e.target.value)}
              placeholder="31350.00"
            />
            <p className="text-xs text-muted-foreground">
              The total as printed by the supplier. Line totals below are checked against it.
            </p>
          </div>
          <div className="space-y-1.5 sm:col-span-2">
            <Label>Evidence attachment note</Label>
            <Textarea
              value={evidenceNote}
              onChange={(e) => setEvidenceNote(e.target.value)}
              placeholder="e.g. PDF scanned to Accounts folder INV-0412"
            />
          </div>
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="flex items-center gap-2 text-base">
            <input
              type="checkbox"
              checked={isImport}
              onChange={(e) => setIsImport(e.target.checked)}
            />
            Imported shipment — wharfage, cartage, storage, customs
          </CardTitle>
        </CardHeader>
        {isImport && (
          <CardContent className="grid sm:grid-cols-2 gap-3">
            <p className="sm:col-span-2 text-xs text-muted-foreground">
              Enter each charge once for the whole shipment. Handling costs are spread across the
              lines by weight; customs duty is spread by line value, since duty is assessed on
              customs value rather than kilograms. The result is added to each bale's cost per kg.
            </p>
            {(
              [
                ["Wharfage (K)", wharfage, setWharfage],
                ["Cartage (K)", cartage, setCartage],
                ["Storage (K)", storage, setStorage],
                ["Customs duty (K)", customsDuty, setCustomsDuty],
                ["Other charges (K)", otherCharges, setOtherCharges],
              ] as Array<[string, string, (v: string) => void]>
            ).map(([label, value, set]) => (
              <div className="space-y-1.5" key={label}>
                <Label>{label}</Label>
                <Input
                  type="number"
                  step="0.01"
                  min="0"
                  value={value}
                  onChange={(e) => set(e.target.value)}
                />
              </div>
            ))}
            <div className="space-y-1.5 sm:col-span-2">
              <Label>Charges note (agent, entry number)</Label>
              <Input
                value={chargesNote}
                onChange={(e) => setChargesNote(e.target.value)}
                placeholder="e.g. clearing agent invoice CA-2214, customs entry 88431"
              />
            </div>
          </CardContent>
        )}
      </Card>

      {lines.map((line, i) => (
        <Card key={i}>
          <CardHeader className="flex-row items-center justify-between space-y-0">
            <CardTitle>Line {i + 1}</CardTitle>
            {lines.length > 1 && (
              <Button type="button" variant="ghost" size="sm" onClick={() => setLines((p) => p.filter((_, j) => j !== i))}>
                Remove
              </Button>
            )}
          </CardHeader>
          <CardContent className="grid sm:grid-cols-2 gap-3">
            <div className="space-y-1.5">
              <Label>Item code</Label>
              <Input value={line.itemCode} onChange={(e) => updateLine(i, { itemCode: e.target.value })} required />
            </div>
            <div className="space-y-1.5">
              <Label>Description</Label>
              <Input
                value={line.description}
                onChange={(e) => updateLine(i, { description: e.target.value })}
                placeholder="MIXED BALES 45Kg UNIVERSAL"
              />
            </div>
            <div className="space-y-1.5">
              <Label>Bale weight kg (each)</Label>
              <Input
                type="number"
                step="0.001"
                value={line.baleWeightKg}
                onChange={(e) => updateLine(i, { baleWeightKg: e.target.value })}
              />
            </div>
            <div className="space-y-1.5">
              <Label>Quantity ordered</Label>
              <Input
                type="number"
                step="1"
                min="0"
                value={line.quantityOrdered}
                onChange={(e) => updateLine(i, { quantityOrdered: e.target.value })}
              />
            </div>
            <div className="space-y-1.5">
              <Label>Quantity supplied (shipped)</Label>
              <Input
                type="number"
                step="1"
                min="0"
                value={line.quantitySupplied}
                onChange={(e) => updateLine(i, { quantitySupplied: e.target.value })}
              />
            </div>
            <div className="space-y-1.5 sm:col-span-2">
              <Label>Line total from the document (K)</Label>
              <Input
                type="number"
                step="0.01"
                value={line.lineTotal}
                onChange={(e) => updateLine(i, { lineTotal: e.target.value })}
                placeholder="23250.00"
              />
            </div>
            <div className="space-y-1.5">
              <Label>Normal price (per kg)</Label>
              <Input
                type="number"
                step="0.0001"
                value={line.normalPrice}
                onChange={(e) => updateLine(i, { normalPrice: e.target.value })}
                required
              />
            </div>
            <div className="space-y-1.5">
              <Label>Discounted price (per kg)</Label>
              <Input
                type="number"
                step="0.0001"
                value={line.discountedPrice}
                onChange={(e) => updateLine(i, { discountedPrice: e.target.value })}
                required
              />
            </div>
            <LineCostPreview line={line} />
            <div className="space-y-1.5">
              <Label>GST status</Label>
              <Select value={line.gstStatus} onChange={(e) => updateLine(i, { gstStatus: e.target.value })}>
                {GST_STATUSES.map((g) => (
                  <option key={g} value={g}>
                    {g}
                  </option>
                ))}
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label>Effective date</Label>
              <Input
                type="date"
                value={line.effectiveDate}
                onChange={(e) => updateLine(i, { effectiveDate: e.target.value })}
                required
              />
            </div>
            <div className="space-y-1.5">
              <Label>Freight adjustment</Label>
              <Input
                type="number"
                step="0.0001"
                value={line.freightAdjustment}
                onChange={(e) => updateLine(i, { freightAdjustment: e.target.value })}
              />
            </div>
            <div className="space-y-1.5">
              <Label>Landed-cost adjustment</Label>
              <Input
                type="number"
                step="0.0001"
                value={line.landedCostAdjustment}
                onChange={(e) => updateLine(i, { landedCostAdjustment: e.target.value })}
              />
            </div>
          </CardContent>
        </Card>
      ))}

      <Reconciliation
        lines={lines}
        invoiceTotal={invoiceTotal}
        charges={
          isImport
            ? Number(wharfage || 0) +
              Number(cartage || 0) +
              Number(storage || 0) +
              Number(customsDuty || 0) +
              Number(otherCharges || 0)
            : 0
        }
      />

      <div className="flex flex-wrap gap-2">
        <Button type="button" variant="secondary" onClick={() => setLines((p) => [...p, emptyLine()])}>
          Add line
        </Button>
        <Button type="submit" disabled={saving}>
          {saving ? "Saving…" : "Save invoice"}
        </Button>
      </div>
    </form>
  );
}
