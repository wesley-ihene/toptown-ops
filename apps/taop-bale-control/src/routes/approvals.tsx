import { createFileRoute, Link } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { AppShell } from "@/components/taop/app-shell";
import { PageHelp, APPROVAL_STEPS, APPROVAL_WARNING } from "@/components/taop/page-help";
import { AuthGate } from "@/components/taop/auth-gate";
import { DecisionBadge, GpBadge, StatusBadge } from "@/components/taop/status-badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { formatKina } from "@/lib/taop/gp";
import { listBales } from "@/lib/taop/server";

export const Route = createFileRoute("/approvals")({
  component: ApprovalsPage,
});

function ApprovalsPage() {
  return (
    <AuthGate>
      <AppShell>
        <ApprovalsBody />
      </AppShell>
    </AuthGate>
  );
}

function ApprovalsBody() {
  const [rows, setRows] = useState<Awaited<ReturnType<typeof listBales>>>([]);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    Promise.all([
      listBales({ data: { status: "hold" } }),
      listBales({ data: { status: "submitted" } }),
      listBales({ data: { status: "approved" } }),
    ])
      .then(([h, s, a]) => setRows([...h, ...s, ...a]))
      .catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
  }, []);

  if (err) return <p className="text-sm text-danger">{err}</p>;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Recheck & approval queue</h1>
        <p className="text-sm text-muted-foreground mt-1">
          Below-target bales auto-hold. Supervisor rechecks create new versions. Management approves release.
        </p>
      </div>

      <PageHelp steps={APPROVAL_STEPS} warning={APPROVAL_WARNING} />

      <Card>
        <CardHeader>
          <CardTitle>Queue</CardTitle>
          <CardDescription>Hold, submitted, and approved-awaiting-rail</CardDescription>
        </CardHeader>
        <CardContent className="space-y-2">
          {rows.map((b) => (
            <Link
              key={b.id}
              to="/bales/$id"
              params={{ id: String(b.id) }}
              className="flex flex-col sm:flex-row sm:items-center justify-between gap-3 rounded-lg border border-border px-3 py-3 hover:bg-accent/40 transition-colors"
            >
              <div>
                <div className="font-medium text-sm">
                  Bale #{b.baleNumber} · {b.itemCode}
                  {b.description ? ` – ${b.description}` : ""} · {b.branch}
                </div>
                <div className="flex flex-wrap gap-2 mt-1.5">
                  <StatusBadge status={b.status} />
                  <DecisionBadge decision={b.decision} />
                </div>
              </div>
              <div className="text-right space-y-1">
                <GpBadge gpPct={b.gpPct} />
                <div className="text-xs text-muted-foreground tabular">
                  {formatKina(b.totalSales)} sales
                </div>
              </div>
            </Link>
          ))}
          {rows.length === 0 && (
            <p className="text-sm text-muted-foreground">Queue is clear.</p>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
