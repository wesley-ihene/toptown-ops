import { createFileRoute, Link, Outlet, useRouterState } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { DecisionBadge, GpBadge, StatusBadge } from "@/components/taop/status-badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent } from "@/components/ui/card";
import { Select } from "@/components/ui/select";
import { formatKina } from "@/lib/taop/gp";
import { listBales } from "@/lib/taop/server";

export const Route = createFileRoute("/bales")({
  component: BalesPage,
});

function BalesPage() {
  // /bales/new and /bales/$id are registered as CHILDREN of this route, so
  // this component stays mounted for them. Without rendering <Outlet /> the
  // child never appears and the page looks frozen. Children supply their own
  // AuthGate + AppShell, so on a child route we render the outlet bare —
  // wrapping it here would nest two shells.
  const pathname = useRouterState({ select: (s) => s.location.pathname });
  const isChildRoute = pathname.replace(/\/+$/, "") !== "/bales";

  if (isChildRoute) return <Outlet />;

  return (
    <AuthGate>
      <AppShell>
        <BalesBody />
      </AppShell>
    </AuthGate>
  );
}

function BalesBody() {
  const [status, setStatus] = useState("");
  const [rows, setRows] = useState<Awaited<ReturnType<typeof listBales>>>([]);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    listBales({ data: status ? { status } : {} })
      .then(setRows)
      .catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
  }, [status]);

  if (err) return <p className="text-sm text-danger">{err}</p>;

  return (
    <div className="space-y-6">
      <div className="flex flex-col sm:flex-row sm:items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Bale history</h1>
          <p className="text-sm text-muted-foreground mt-1">
            Latest version shown. Open a bale for full version history and WhatsApp message.
          </p>
        </div>
        <Button asChild>
          <Link to="/bales/new">Process bale</Link>
        </Button>
      </div>

      <div className="flex items-center gap-2">
        <Select value={status} onChange={(e) => setStatus(e.target.value)} className="max-w-xs">
          <option value="">All statuses</option>
          <option value="hold">Hold</option>
          <option value="approved">Approved</option>
          <option value="released">Released</option>
          <option value="rejected">Rejected</option>
          <option value="submitted">Submitted</option>
        </Select>
      </div>

      <div className="space-y-2">
        {rows.map((b) => (
          <Link key={b.id} to="/bales/$id" params={{ id: String(b.id) }}>
            <Card className="hover:bg-accent/30 transition-colors mb-2">
              <CardContent className="p-4 flex flex-col sm:flex-row sm:items-center justify-between gap-3">
                <div className="min-w-0 space-y-1">
                  <div className="font-medium">
                    Bale #{b.baleNumber} · {b.itemCode}
                    {b.description ? ` – ${b.description}` : ""}
                  </div>
                  <div className="text-xs text-muted-foreground flex flex-wrap gap-x-3 gap-y-1">
                    <span>{b.branch}</span>
                    <span>{b.processDate}</span>
                    <span>Inv {b.invoiceNumber}</span>
                    <span>v{b.currentVersion}</span>
                    {b.isQualityException && <span className="text-warning">Quality exception</span>}
                  </div>
                  <div className="flex flex-wrap gap-2 pt-1">
                    <StatusBadge status={b.status} />
                    <DecisionBadge decision={b.decision} />
                  </div>
                </div>
                <div className="text-right space-y-1 shrink-0">
                  <GpBadge gpPct={b.gpPct} />
                  <div className="text-xs text-muted-foreground tabular">
                    Sales {formatKina(b.totalSales)}
                    {"costTotal" in b && b.costTotal != null ? ` · Cost ${formatKina(b.costTotal as number)}` : ""}
                  </div>
                </div>
              </CardContent>
            </Card>
          </Link>
        ))}
        {rows.length === 0 && (
          <p className="text-sm text-muted-foreground">No bales match this filter.</p>
        )}
      </div>
    </div>
  );
}
