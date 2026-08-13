import { createFileRoute, Link } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { formatKina } from "@/lib/taop/gp";
import { getInvoice } from "@/lib/taop/server";

export const Route = createFileRoute("/invoices/$id")({
  component: InvoiceDetailPage,
});

function InvoiceDetailPage() {
  return (
    <AuthGate>
      <AppShell>
        <InvoiceDetailBody />
      </AppShell>
    </AuthGate>
  );
}

function InvoiceDetailBody() {
  const { id } = Route.useParams();
  const [data, setData] = useState<Awaited<ReturnType<typeof getInvoice>> | null>(null);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    getInvoice({ data: { id: Number(id) } })
      .then(setData)
      .catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
  }, [id]);

  if (err) return <p className="text-sm text-danger">{err}</p>;
  if (!data) return <p className="text-sm text-muted-foreground animate-pulse">Loading…</p>;

  const inv = data.invoice;

  return (
    <div className="space-y-6">
      <div className="flex items-start justify-between gap-3">
        <div>
          <Button variant="ghost" size="sm" asChild className="mb-2 -ml-2">
            <Link to="/invoices">Back</Link>
          </Button>
          <h1 className="text-xl font-semibold">{inv.invoice_number}</h1>
          <p className="text-sm text-muted-foreground">
            {inv.supplier_name} · {inv.invoice_date}
          </p>
        </div>
      </div>

      <div className="grid sm:grid-cols-3 gap-3 text-sm">
        <Meta label="Shipment" value={inv.shipment_ref ?? "—"} />
        <Meta label="Container" value={inv.container_ref ?? "—"} />
        <Meta label="Evidence" value={inv.evidence_note ?? "—"} />
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Cost lines</CardTitle>
        </CardHeader>
        <CardContent className="overflow-x-auto">
          <table className="w-full text-sm">
            <thead>
              <tr className="text-left text-muted-foreground border-b border-border">
                <th className="py-2 pr-3 font-medium">Item</th>
                <th className="py-2 pr-3 font-medium">Eff. date</th>
                <th className="py-2 pr-3 font-medium">GST</th>
                <th className="py-2 pr-3 font-medium">Wt kg</th>
                {data.canSeeCost && (
                  <>
                    <th className="py-2 pr-3 font-medium">Normal</th>
                    <th className="py-2 pr-3 font-medium">Discounted</th>
                    <th className="py-2 pr-3 font-medium">Freight</th>
                    <th className="py-2 pr-3 font-medium">Landed adj</th>
                    <th className="py-2 pr-3 font-medium">Unit cost</th>
                  </>
                )}
              </tr>
            </thead>
            <tbody>
              {data.lines.map((l) => (
                <tr key={l.id} className="border-b border-border/60">
                  <td className="py-2.5 pr-3 font-medium">{l.itemCode}</td>
                  <td className="py-2.5 pr-3 tabular">{l.effectiveDate}</td>
                  <td className="py-2.5 pr-3">{l.gstStatus}</td>
                  <td className="py-2.5 pr-3 tabular">{l.baleWeightKg ?? "—"}</td>
                  {data.canSeeCost && (
                    <>
                      <td className="py-2.5 pr-3 tabular">{formatKina(l.normalPrice ?? 0)}</td>
                      <td className="py-2.5 pr-3 tabular">{formatKina(l.discountedPrice ?? 0)}</td>
                      <td className="py-2.5 pr-3 tabular">{formatKina(l.freightAdjustment ?? 0)}</td>
                      <td className="py-2.5 pr-3 tabular">{formatKina(l.landedCostAdjustment ?? 0)}</td>
                      <td className="py-2.5 pr-3 tabular font-medium text-primary">
                        {formatKina(l.unitCost ?? 0)}
                      </td>
                    </>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
          {!data.canSeeCost && (
            <p className="text-xs text-warning mt-3">Unit costs hidden for pricing clerk role.</p>
          )}
        </CardContent>
      </Card>
    </div>
  );
}

function Meta({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-lg border border-border bg-card px-3 py-2.5">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="font-medium mt-0.5">{value}</div>
    </div>
  );
}
