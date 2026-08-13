import { createFileRoute } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { listAudit } from "@/lib/taop/server";

export const Route = createFileRoute("/audit")({
  component: AuditPage,
});

function AuditPage() {
  return (
    <AuthGate>
      <AppShell>
        <AuditBody />
      </AppShell>
    </AuthGate>
  );
}

function AuditBody() {
  const [rows, setRows] = useState<Awaited<ReturnType<typeof listAudit>>>([]);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    listAudit()
      .then(setRows)
      .catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
  }, []);

  if (err) return <p className="text-sm text-danger">{err}</p>;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Audit trail</h1>
        <p className="text-sm text-muted-foreground mt-1">
          Complete log of submissions, rechecks, decisions, overrides and releases.
        </p>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Recent activity</CardTitle>
          <CardDescription>Newest first</CardDescription>
        </CardHeader>
        <CardContent className="space-y-2">
          {rows.map((r) => (
            <div key={r.id} className="rounded-lg border border-border px-3 py-2.5 text-sm">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <span className="font-medium">
                  {r.action} · {r.entityType} #{r.entityId}
                </span>
                <span className="text-xs text-muted-foreground">
                  {new Date(r.createdAt).toLocaleString()}
                </span>
              </div>
              <div className="text-xs text-muted-foreground mt-0.5">
                {r.actorName ?? "system"}
              </div>
              {r.details && (
                <pre className="mt-2 text-[11px] text-muted-foreground overflow-x-auto whitespace-pre-wrap">
                  {r.details}
                </pre>
              )}
            </div>
          ))}
          {rows.length === 0 && (
            <p className="text-sm text-muted-foreground">No audit entries yet.</p>
          )}
        </CardContent>
      </Card>
    </div>
  );
}
