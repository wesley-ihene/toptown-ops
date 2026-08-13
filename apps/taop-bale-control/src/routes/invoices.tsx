import { createFileRoute, Link, Outlet, useRouterState } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { listInvoices } from "@/lib/taop/server";

export const Route = createFileRoute("/invoices")({
  component: InvoicesPage,
});

function InvoicesPage() {
  // /invoices/new and /invoices/$id are registered as CHILDREN of this route,
  // so this component stays mounted for them. Without rendering <Outlet /> the
  // child never appears and the page looks frozen ("Register invoice" did
  // nothing). Children supply their own AuthGate + AppShell, so on a child
  // route we render the outlet bare — wrapping it here would nest two shells.
  const pathname = useRouterState({ select: (s) => s.location.pathname });
  const isChildRoute = pathname.replace(/\/+$/, "") !== "/invoices";

  if (isChildRoute) return <Outlet />;

  return (
    <AuthGate>
      <AppShell>
        <InvoicesBody />
      </AppShell>
    </AuthGate>
  );
}

function InvoicesBody() {
  const [data, setData] = useState<Awaited<ReturnType<typeof listInvoices>> | null>(null);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    listInvoices()
      .then(setData)
      .catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
  }, []);

  if (err) return <p className="text-sm text-danger">{err}</p>;
  if (!data) return <p className="text-sm text-muted-foreground animate-pulse">Loading invoices…</p>;

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Supplier invoice & cost registry</h1>
          <p className="text-sm text-muted-foreground mt-1">
            Costs are per invoice — never a permanent price per item. Each bale links to an exact invoice line.
          </p>
        </div>
        {data.canManage && (
          <Button asChild>
            <Link to="/invoices/new">Register invoice</Link>
          </Button>
        )}
      </div>

      {!data.canSeeCost && (
        <div className="rounded-lg border border-warning/30 bg-warning/5 px-4 py-3 text-sm text-warning">
          Supplier cost is hidden for your role. You can still process bales by selecting the invoice reference.
        </div>
      )}

      <div className="space-y-2">
        {data.invoices.map((inv) => (
          <Link key={inv.id} to="/invoices/$id" params={{ id: String(inv.id) }}>
            <Card className="hover:bg-accent/30 transition-colors mb-2">
              <CardHeader className="pb-2">
                <div className="flex items-start justify-between gap-3">
                  <div>
                    <CardTitle className="text-base">{inv.invoice_number}</CardTitle>
                    <CardDescription>
                      {inv.supplier_name} ({inv.supplier_code}) · {inv.invoice_date}
                    </CardDescription>
                  </div>
                  <span className="text-xs text-muted-foreground tabular">{inv.line_count} lines</span>
                </div>
              </CardHeader>
              <CardContent className="text-xs text-muted-foreground flex flex-wrap gap-x-4 gap-y-1">
                <span>Shipment: {inv.shipment_ref ?? "—"}</span>
                <span>Container: {inv.container_ref ?? "—"}</span>
                {inv.evidence_note && <span>Evidence: {inv.evidence_note}</span>}
              </CardContent>
            </Card>
          </Link>
        ))}
        {data.invoices.length === 0 && (
          <p className="text-sm text-muted-foreground">No invoices registered yet.</p>
        )}
      </div>
    </div>
  );
}
