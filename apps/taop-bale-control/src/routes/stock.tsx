import { createFileRoute } from "@tanstack/react-router";
import { useCallback, useEffect, useState } from "react";
import { toast } from "sonner";
import { PageHelp, STOCK_STEPS, STOCK_WARNING } from "@/components/taop/page-help";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Select } from "@/components/ui/select";
import { getMyProfile, listInvoices } from "@/lib/taop/server";
import {
  listBranchesWithCentre,
  listCentreStock,
  listCentreUnits,
  listCentres,
  listShopStock,
  listTransfers,
  receiveStock,
  transferStock,
} from "@/lib/taop/stock";
import { canManageStock, type AppProfile } from "@/lib/taop/types";

export const Route = createFileRoute("/stock")({
  component: StockPage,
});

function StockPage() {
  return (
    <AuthGate>
      <AppShell>
        <StockBody />
      </AppShell>
    </AuthGate>
  );
}

type Centre = Awaited<ReturnType<typeof listCentres>>[number];
type Branch = Awaited<ReturnType<typeof listBranchesWithCentre>>[number];
type CentreStock = Awaited<ReturnType<typeof listCentreStock>>[number];
type CentreUnit = Awaited<ReturnType<typeof listCentreUnits>>[number];
type ShopStock = Awaited<ReturnType<typeof listShopStock>>[number];
type Transfer = Awaited<ReturnType<typeof listTransfers>>[number];

const kina = (v: unknown) =>
  `K${Number(v ?? 0).toLocaleString("en-PG", {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  })}`;

function StockBody() {
  const [profile, setProfile] = useState<AppProfile | null>(null);
  const [centres, setCentres] = useState<Centre[]>([]);
  const [branches, setBranches] = useState<Branch[]>([]);
  const [centreStock, setCentreStock] = useState<CentreStock[]>([]);
  const [shopStock, setShopStock] = useState<ShopStock[]>([]);
  const [transfers, setTransfers] = useState<Transfer[]>([]);
  const [err, setErr] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);

  const refresh = useCallback(async () => {
    const [cs, ss, tr] = await Promise.all([listCentreStock(), listShopStock(), listTransfers()]);
    setCentreStock(cs);
    setShopStock(ss);
    setTransfers(tr);
  }, []);

  useEffect(() => {
    (async () => {
      try {
        const [me, c, b] = await Promise.all([
          getMyProfile(),
          listCentres(),
          listBranchesWithCentre(),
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

  if (err) return <p className="text-sm text-danger">{err}</p>;
  if (loading) return <p className="text-sm text-muted-foreground animate-pulse">Loading stock…</p>;

  const allowed = profile ? canManageStock(profile.role) : false;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Stock & transfers</h1>
        <p className="text-sm text-muted-foreground mt-1">
          Supplier invoices are allocated to an inventory centre. Stock is received into that
          centre, then transferred to the shops it serves — freight on each movement is added to
          the cost of the bales that moved.
        </p>
      </div>

      <PageHelp steps={STOCK_STEPS} warning={STOCK_WARNING} />

      {!allowed && (
        <div className="rounded-lg border border-warning/30 bg-warning/5 px-4 py-3 text-sm text-warning">
          Your role can view stock but not receive or transfer it. That is done by Accounts or
          Procurement.
        </div>
      )}

      <CentreMap centres={centres} branches={branches} />

      {allowed && <ReceivePanel centres={centres} onDone={refresh} />}
      {allowed && <TransferPanel centres={centres} branches={branches} onDone={refresh} />}

      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">Held at centres</CardTitle>
          <CardDescription>Received but not yet sent to a shop.</CardDescription>
        </CardHeader>
        <CardContent>
          {centreStock.length === 0 ? (
            <p className="text-sm text-muted-foreground">No stock currently held at a centre.</p>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead className="text-xs text-muted-foreground">
                  <tr className="text-left border-b border-border">
                    <th className="py-2 pr-3">Centre</th>
                    <th className="py-2 pr-3">Item</th>
                    <th className="py-2 pr-3">Invoice</th>
                    <th className="py-2 pr-3 text-right">Units</th>
                    <th className="py-2 pr-3 text-right">Weight kg</th>
                    <th className="py-2 text-right">Cost/kg</th>
                  </tr>
                </thead>
                <tbody>
                  {centreStock.map((r) => (
                    <tr
                      key={`${r.centre_id}-${r.invoice_line_id}`}
                      className="border-b border-border/50"
                    >
                      <td className="py-2 pr-3">{r.centre_name}</td>
                      <td className="py-2 pr-3 font-medium">{r.item_code}</td>
                      <td className="py-2 pr-3 text-muted-foreground">{r.invoice_number}</td>
                      <td className="py-2 pr-3 text-right tabular">{r.units}</td>
                      <td className="py-2 pr-3 text-right tabular">
                        {Number(r.total_weight).toLocaleString()}
                      </td>
                      <td className="py-2 text-right tabular">{kina(r.unit_cost)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader className="pb-3">
          <CardTitle className="text-base">At shops, awaiting pricing</CardTitle>
          <CardDescription>
            Delivered stock. Pricing a bale consumes the oldest matching unit and inherits its
            freight.
          </CardDescription>
        </CardHeader>
        <CardContent>
          {shopStock.length === 0 ? (
            <p className="text-sm text-muted-foreground">Nothing waiting at a shop.</p>
          ) : (
            <div className="overflow-x-auto">
              <table className="w-full text-sm">
                <thead className="text-xs text-muted-foreground">
                  <tr className="text-left border-b border-border">
                    <th className="py-2 pr-3">Shop</th>
                    <th className="py-2 pr-3">Item</th>
                    <th className="py-2 pr-3 text-right">Units</th>
                    <th className="py-2 pr-3 text-right">Weight kg</th>
                    <th className="py-2 text-right">Freight/kg</th>
                  </tr>
                </thead>
                <tbody>
                  {shopStock.map((r) => (
                    <tr key={`${r.branch_id}-${r.item_code}`} className="border-b border-border/50">
                      <td className="py-2 pr-3">{r.branch_name}</td>
                      <td className="py-2 pr-3 font-medium">{r.item_code}</td>
                      <td className="py-2 pr-3 text-right tabular">{r.units}</td>
                      <td className="py-2 pr-3 text-right tabular">
                        {Number(r.total_weight).toLocaleString()}
                      </td>
                      <td className="py-2 text-right tabular">
                        {Number(r.avg_freight_per_kg ?? 0).toFixed(4)}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </CardContent>
      </Card>

      {transfers.length > 0 && (
        <Card>
          <CardHeader className="pb-3">
            <CardTitle className="text-base">Recent transfers</CardTitle>
          </CardHeader>
          <CardContent className="space-y-1">
            {transfers.slice(0, 25).map((t) => (
              <div
                key={t.id}
                className="text-xs text-muted-foreground flex flex-wrap gap-x-3 border-b border-border/40 py-1.5"
              >
                <span className="font-medium text-foreground">{t.unit_number}</span>
                <span>
                  {t.centre_name} → {t.branch_name}
                </span>
                <span>freight {kina(t.freight_amount)}</span>
                <span>{t.transferred_at.slice(0, 16).replace("T", " ")}</span>
                <span>by {t.transferred_by}</span>
              </div>
            ))}
          </CardContent>
        </Card>
      )}
    </div>
  );
}

function CentreMap({ centres, branches }: { centres: Centre[]; branches: Branch[] }) {
  return (
    <div className="grid sm:grid-cols-2 gap-3">
      {centres.map((c) => (
        <Card key={c.id}>
          <CardHeader className="pb-2">
            <CardTitle className="text-base">{c.name}</CardTitle>
            {c.notes && <CardDescription>{c.notes}</CardDescription>}
          </CardHeader>
          <CardContent className="text-sm text-muted-foreground">
            Serves:{" "}
            {branches
              .filter((b) => b.centre_id === c.id)
              .map((b) => b.name)
              .join(", ") || "no shops yet"}
          </CardContent>
        </Card>
      ))}
    </div>
  );
}

/* ------------------------------------------------------------- receiving */

function ReceivePanel({ centres, onDone }: { centres: Centre[]; onDone: () => Promise<void> }) {
  const [open, setOpen] = useState(false);
  const [invoices, setInvoices] = useState<Array<{ id: number; label: string }>>([]);
  const [lines, setLines] = useState<Array<{ id: number; label: string }>>([]);
  const [invoiceId, setInvoiceId] = useState("");
  const [lineId, setLineId] = useState("");
  const [centreId, setCentreId] = useState("");
  const [qty, setQty] = useState("");
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (!open) return;
    listInvoices()
      .then((r) =>
        setInvoices(
          r.invoices.map((i) => ({
            id: i.id,
            label: `${i.invoice_number} — ${i.supplier_name} (${i.invoice_date})`,
          })),
        ),
      )
      .catch(() => toast.error("Could not load invoices"));
  }, [open]);

  useEffect(() => {
    if (!invoiceId) {
      setLines([]);
      return;
    }
    import("@/lib/taop/server")
      .then((m) => m.getInvoice({ data: { id: Number(invoiceId) } }))
      .then((inv) =>
        setLines(
          inv.lines.map((l) => ({
            id: l.id,
            label: `${l.itemCode} — ${l.baleWeightKg ?? 0} kg per bale`,
          })),
        ),
      )
      .catch(() => toast.error("Could not load invoice lines"));
  }, [invoiceId]);

  async function submit() {
    if (!lineId || !centreId || !qty) {
      toast.error("Invoice line, centre and quantity are all required");
      return;
    }
    setBusy(true);
    try {
      const res = await receiveStock({
        data: {
          invoiceLineId: Number(lineId),
          centreId: Number(centreId),
          quantity: Number(qty),
        },
      });
      toast.success(`Received ${res.created} unit(s): ${res.first} … ${res.last}`);
      setQty("");
      await onDone();
    } catch (e) {
      toast.error(e instanceof Error ? e.message : "Could not receive stock");
    } finally {
      setBusy(false);
    }
  }

  return (
    <Card>
      <CardHeader className="flex-row items-center justify-between space-y-0 pb-3">
        <div>
          <CardTitle className="text-base">Receive stock into a centre</CardTitle>
          <CardDescription>Book the bales an invoice covers into their centre.</CardDescription>
        </div>
        <Button type="button" variant={open ? "ghost" : "default"} size="sm" onClick={() => setOpen((v) => !v)}>
          {open ? "Cancel" : "Receive"}
        </Button>
      </CardHeader>
      {open && (
        <CardContent className="grid sm:grid-cols-2 gap-3">
          <div className="space-y-1.5 sm:col-span-2">
            <Label>Invoice</Label>
            <Select value={invoiceId} onChange={(e) => setInvoiceId(e.target.value)}>
              <option value="">Select invoice…</option>
              {invoices.map((i) => (
                <option key={i.id} value={i.id}>
                  {i.label}
                </option>
              ))}
            </Select>
          </div>
          <div className="space-y-1.5 sm:col-span-2">
            <Label>Cost line</Label>
            <Select value={lineId} onChange={(e) => setLineId(e.target.value)} disabled={!lines.length}>
              <option value="">{lines.length ? "Select item…" : "Choose an invoice first"}</option>
              {lines.map((l) => (
                <option key={l.id} value={l.id}>
                  {l.label}
                </option>
              ))}
            </Select>
          </div>
          <div className="space-y-1.5">
            <Label>Centre</Label>
            <Select value={centreId} onChange={(e) => setCentreId(e.target.value)}>
              <option value="">Select centre…</option>
              {centres.map((c) => (
                <option key={c.id} value={c.id}>
                  {c.name}
                </option>
              ))}
            </Select>
          </div>
          <div className="space-y-1.5">
            <Label>Number of bales</Label>
            <Input type="number" min="1" step="1" value={qty} onChange={(e) => setQty(e.target.value)} />
          </div>
          <div className="sm:col-span-2">
            <Button type="button" disabled={busy} onClick={submit}>
              {busy ? "Receiving…" : "Receive into centre"}
            </Button>
          </div>
        </CardContent>
      )}
    </Card>
  );
}

/* ------------------------------------------------------------ transferring */

function TransferPanel({
  centres,
  branches,
  onDone,
}: {
  centres: Centre[];
  branches: Branch[];
  onDone: () => Promise<void>;
}) {
  const [open, setOpen] = useState(false);
  const [centreId, setCentreId] = useState("");
  const [branchId, setBranchId] = useState("");
  const [units, setUnits] = useState<CentreUnit[]>([]);
  const [selected, setSelected] = useState<number[]>([]);
  const [freight, setFreight] = useState("0");
  const [reference, setReference] = useState("");
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    setSelected([]);
    setBranchId("");
    if (!centreId) {
      setUnits([]);
      return;
    }
    listCentreUnits({ data: { centreId: Number(centreId) } })
      .then(setUnits)
      .catch(() => toast.error("Could not load centre stock"));
  }, [centreId]);

  const eligible = branches.filter((b) => !centreId || b.centre_id === Number(centreId));
  const totalWeight = units
    .filter((u) => selected.includes(u.id))
    .reduce((a, u) => a + Number(u.weight_kg), 0);
  const freightPerKg = totalWeight > 0 ? Number(freight || 0) / totalWeight : 0;

  async function submit() {
    if (!selected.length || !branchId) {
      toast.error("Select at least one bale and a destination shop");
      return;
    }
    setBusy(true);
    try {
      const res = await transferStock({
        data: {
          unitIds: selected,
          toBranchId: Number(branchId),
          freightAmount: Number(freight || 0),
          reference: reference || undefined,
        },
      });
      toast.success(
        `Moved ${res.moved} bale(s) to ${res.branch} — freight ${res.freightPerKg.toFixed(4)}/kg`,
      );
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

  return (
    <Card>
      <CardHeader className="flex-row items-center justify-between space-y-0 pb-3">
        <div>
          <CardTitle className="text-base">Transfer stock to a shop</CardTitle>
          <CardDescription>
            Freight entered here is spread across the weight moved and added to those bales' cost.
          </CardDescription>
        </div>
        <Button type="button" variant={open ? "ghost" : "default"} size="sm" onClick={() => setOpen((v) => !v)}>
          {open ? "Cancel" : "Transfer"}
        </Button>
      </CardHeader>
      {open && (
        <CardContent className="space-y-3">
          <div className="grid sm:grid-cols-2 gap-3">
            <div className="space-y-1.5">
              <Label>From centre</Label>
              <Select value={centreId} onChange={(e) => setCentreId(e.target.value)}>
                <option value="">Select centre…</option>
                {centres.map((c) => (
                  <option key={c.id} value={c.id}>
                    {c.name}
                  </option>
                ))}
              </Select>
            </div>
            <div className="space-y-1.5">
              <Label>To shop</Label>
              <Select
                value={branchId}
                onChange={(e) => setBranchId(e.target.value)}
                disabled={!centreId}
              >
                <option value="">{centreId ? "Select shop…" : "Choose a centre first"}</option>
                {eligible.map((b) => (
                  <option key={b.id} value={b.id}>
                    {b.name}
                  </option>
                ))}
              </Select>
            </div>
          </div>

          {centreId && (
            <div className="rounded-lg border border-border">
              <div className="flex items-center justify-between px-3 py-2 border-b border-border text-sm">
                <span className="font-medium">
                  {units.length} bale(s) available · {selected.length} selected
                </span>
                <div className="flex gap-2">
                  <Button
                    type="button"
                    variant="ghost"
                    size="sm"
                    onClick={() => setSelected(units.map((u) => u.id))}
                  >
                    Select all
                  </Button>
                  <Button type="button" variant="ghost" size="sm" onClick={() => setSelected([])}>
                    Clear
                  </Button>
                </div>
              </div>
              <div className="max-h-64 overflow-y-auto divide-y divide-border/50">
                {units.length === 0 && (
                  <p className="text-sm text-muted-foreground px-3 py-3">
                    No stock held at this centre.
                  </p>
                )}
                {units.map((u) => (
                  <label
                    key={u.id}
                    className="flex items-center gap-3 px-3 py-2 text-sm cursor-pointer hover:bg-accent/30"
                  >
                    <input
                      type="checkbox"
                      checked={selected.includes(u.id)}
                      onChange={(e) =>
                        setSelected((prev) =>
                          e.target.checked ? [...prev, u.id] : prev.filter((x) => x !== u.id),
                        )
                      }
                    />
                    <span className="font-medium">{u.unit_number}</span>
                    <span className="text-muted-foreground">{u.item_code}</span>
                    <span className="text-muted-foreground ml-auto tabular">
                      {Number(u.weight_kg)} kg · {kina(u.unit_cost)}/kg
                    </span>
                  </label>
                ))}
              </div>
            </div>
          )}

          <div className="grid sm:grid-cols-2 gap-3">
            <div className="space-y-1.5">
              <Label>Total freight for this movement (K)</Label>
              <Input
                type="number"
                step="0.01"
                min="0"
                value={freight}
                onChange={(e) => setFreight(e.target.value)}
              />
            </div>
            <div className="space-y-1.5">
              <Label>Reference (truck, docket, carrier)</Label>
              <Input value={reference} onChange={(e) => setReference(e.target.value)} />
            </div>
          </div>

          {selected.length > 0 && (
            <div className="rounded-md border border-border bg-muted/30 px-3 py-2 text-sm text-muted-foreground">
              {selected.length} bale(s), {totalWeight.toLocaleString()} kg — freight works out to{" "}
              <span className="font-medium text-foreground">K{freightPerKg.toFixed(4)}/kg</span>,
              added to the cost of each bale moved.
            </div>
          )}

          <Button type="button" disabled={busy} onClick={submit}>
            {busy ? "Transferring…" : "Transfer to shop"}
          </Button>
        </CardContent>
      )}
    </Card>
  );
}
