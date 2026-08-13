import { createFileRoute, Link } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import {
  Bar,
  BarChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { GpBadge, StatusBadge } from "@/components/taop/status-badge";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { formatKina } from "@/lib/taop/gp";
import { getDashboard } from "@/lib/taop/server";

export const Route = createFileRoute("/")({
  component: DashboardPage,
});

function DashboardPage() {
  return (
    <AuthGate>
      <AppShell>
        <DashboardBody />
      </AppShell>
    </AuthGate>
  );
}

function DashboardBody() {
  const [data, setData] = useState<Awaited<ReturnType<typeof getDashboard>> | null>(null);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    getDashboard()
      .then(setData)
      .catch((e) => setErr(e instanceof Error ? e.message : "Failed to load"));
  }, []);

  if (err) return <p className="text-sm text-danger">{err}</p>;
  if (!data) return <p className="text-sm text-muted-foreground animate-pulse">Loading dashboard…</p>;

  const sc = data.statusCounts;
  const stats = [
    { label: "Processed", value: Object.values(sc).reduce((a, b) => a + b, 0) },
    { label: "On hold", value: sc.hold ?? 0 },
    { label: "Approved", value: (sc.approved ?? 0) + (sc.released ?? 0) },
    { label: "Rejected", value: sc.rejected ?? 0 },
    { label: "Quality exceptions", value: data.qualityExceptions },
  ];

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Control dashboard</h1>
        <p className="text-sm text-muted-foreground mt-1">
          Individual bale reports are the source of truth. Daily figures verify — they never replace — report totals.
        </p>
      </div>

      <div className="grid grid-cols-2 md:grid-cols-3 lg:grid-cols-5 gap-3">
        {stats.map((s) => (
          <Card key={s.label}>
            <CardContent className="p-4">
              <div className="text-xs text-muted-foreground">{s.label}</div>
              <div className="text-2xl font-semibold tabular mt-1">{s.value}</div>
            </CardContent>
          </Card>
        ))}
      </div>

      <div className="grid lg:grid-cols-3 gap-4">
        <Card className="lg:col-span-2">
          <CardHeader>
            <CardTitle>Daily verification</CardTitle>
            <CardDescription>
              Aggregated from latest approved version per bale (or current if none approved)
            </CardDescription>
          </CardHeader>
          <CardContent className="h-64">
            <ResponsiveContainer width="100%" height="100%">
              <BarChart data={data.daily.slice().reverse()}>
                <CartesianGrid strokeDasharray="3 3" stroke="#2a3142" />
                <XAxis dataKey="date" tick={{ fill: "#8b93a7", fontSize: 11 }} />
                <YAxis tick={{ fill: "#8b93a7", fontSize: 11 }} />
                <Tooltip
                  contentStyle={{
                    background: "#141820",
                    border: "1px solid #2a3142",
                    borderRadius: 8,
                  }}
                  labelStyle={{ color: "#e8eaef" }}
                />
                <Bar dataKey="sales" name="Sales (K)" fill="#5eead4" radius={[4, 4, 0, 0]} />
              </BarChart>
            </ResponsiveContainer>
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>Weekly control</CardTitle>
            <CardDescription>From approved/released bales only</CardDescription>
          </CardHeader>
          <CardContent className="space-y-3 text-sm">
            {data.canSeeCost && (
              <Row label="Cost invested" value={formatKina(data.weekly.costInvested)} />
            )}
            <Row label="Sales released" value={formatKina(data.weekly.salesReleased)} />
            {data.canSeeCost && (
              <Row label="Expected GP" value={formatKina(data.weekly.expectedGp)} />
            )}
            {!data.canSeeCost && (
              <p className="text-xs text-warning">Cost and GP amount hidden for your role.</p>
            )}
          </CardContent>
        </Card>
      </div>

      <div className="grid md:grid-cols-2 gap-4">
        <Card>
          <CardHeader>
            <CardTitle>GP by category</CardTitle>
          </CardHeader>
          <CardContent className="space-y-2">
            {data.byCategory.map((c) => (
              <div
                key={c.itemCode}
                className="flex items-center justify-between gap-3 rounded-lg border border-border px-3 py-2.5"
              >
                <div>
                  <div className="font-medium text-sm">{c.itemCode}</div>
                  <div className="text-xs text-muted-foreground">
                    {c.bales} bales · {formatKina(c.sales)} sales
                    {c.cost != null ? ` · ${formatKina(c.cost)} cost` : ""}
                  </div>
                </div>
                <GpBadge gpPct={c.avgGp} />
              </div>
            ))}
            {data.byCategory.length === 0 && (
              <p className="text-sm text-muted-foreground">No bales yet.</p>
            )}
          </CardContent>
        </Card>

        <Card>
          <CardHeader>
            <CardTitle>GP by branch</CardTitle>
          </CardHeader>
          <CardContent className="space-y-2">
            {data.byBranch.map((b) => (
              <div
                key={b.branch}
                className="flex items-center justify-between gap-3 rounded-lg border border-border px-3 py-2.5"
              >
                <div>
                  <div className="font-medium text-sm">{b.branch}</div>
                  <div className="text-xs text-muted-foreground">
                    {b.bales} bales · {formatKina(b.sales)}
                  </div>
                </div>
                <GpBadge gpPct={b.avgGp} />
              </div>
            ))}
          </CardContent>
        </Card>
      </div>

      <Card>
        <CardHeader className="flex-row items-center justify-between space-y-0">
          <div>
            <CardTitle>Held / pending</CardTitle>
            <CardDescription>Awaiting recheck or management decision</CardDescription>
          </div>
          <Link to="/approvals" className="text-sm text-primary hover:underline">
            Open approvals
          </Link>
        </CardHeader>
        <CardContent className="space-y-2">
          {data.holds.map((h) => (
            <Link
              key={h.id}
              to="/bales/$id"
              params={{ id: String(h.id) }}
              className="flex items-center justify-between gap-3 rounded-lg border border-border px-3 py-3 hover:bg-accent/50 transition-colors"
            >
              <div className="min-w-0">
                <div className="font-medium text-sm">
                  Bale #{h.baleNumber} · {h.itemCode}
                </div>
                <div className="text-xs text-muted-foreground flex items-center gap-2 mt-0.5">
                  <StatusBadge status={h.status} />
                </div>
              </div>
              <GpBadge gpPct={h.gpPct} />
            </Link>
          ))}
          {data.holds.length === 0 && (
            <p className="text-sm text-muted-foreground">No bales on hold.</p>
          )}
        </CardContent>
      </Card>
    </div>
  );
}

function Row({ label, value }: { label: string; value: string }) {
  return (
    <div className="flex justify-between gap-4 border-b border-border pb-2 last:border-0">
      <span className="text-muted-foreground">{label}</span>
      <span className="font-medium tabular">{value}</span>
    </div>
  );
}
