import { createFileRoute } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { toast } from "sonner";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Select } from "@/components/ui/select";
import { listProfiles, updateProfileBranch, updateProfileRole } from "@/lib/taop/server";
import { BRANCHES, ROLE_LABELS, ROLES, type Role } from "@/lib/taop/types";

export const Route = createFileRoute("/users")({
  component: UsersPage,
});

function UsersPage() {
  return (
    <AuthGate>
      <AppShell>
        <UsersBody />
      </AppShell>
    </AuthGate>
  );
}

function UsersBody() {
  const [rows, setRows] = useState<Awaited<ReturnType<typeof listProfiles>>>([]);
  const [err, setErr] = useState<string | null>(null);

  function reload() {
    listProfiles()
      .then(setRows)
      .catch((e) => setErr(e instanceof Error ? e.message : "Failed"));
  }

  useEffect(() => {
    reload();
  }, []);

  if (err) return <p className="text-sm text-danger">{err}</p>;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Users & permissions</h1>
        <p className="text-sm text-muted-foreground mt-1">
          Pricing clerks cannot see cost. Managers approve release. Accounts maintain invoices.
        </p>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Profiles</CardTitle>
          <CardDescription>
            Role controls cost visibility and workflow actions. Shop controls whose name appears
            in the Pricer list when a bale is processed there — leave it on "All shops" for staff
            who cover more than one.
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-3">
          {rows.map((u) => (
            <div
              key={u.userId}
              className="flex flex-col sm:flex-row sm:items-center justify-between gap-3 rounded-lg border border-border p-3"
            >
              <div>
                <div className="font-medium text-sm">{u.displayName}</div>
                <div className="text-xs text-muted-foreground">{u.email}</div>
              </div>
              <div className="flex items-center gap-2">
                <Select
                  value={u.role}
                  onChange={async (e) => {
                    try {
                      await updateProfileRole({
                        data: { userId: u.userId, role: e.target.value as Role },
                      });
                      toast.success("Role updated");
                      reload();
                    } catch (err) {
                      toast.error(err instanceof Error ? err.message : "Failed");
                    }
                  }}
                  className="w-44"
                >
                  {ROLES.map((r) => (
                    <option key={r} value={r}>
                      {ROLE_LABELS[r]}
                    </option>
                  ))}
                </Select>
                <Select
                  value={u.branch ?? ""}
                  onChange={async (e) => {
                    try {
                      await updateProfileBranch({
                        data: { userId: u.userId, branch: e.target.value || null },
                      });
                      toast.success("Shop updated");
                      reload();
                    } catch (err) {
                      toast.error(err instanceof Error ? err.message : "Failed");
                    }
                  }}
                  className="w-52"
                >
                  {/* Blank means the person appears in every shop's Pricer list. */}
                  <option value="">All shops</option>
                  {BRANCHES.map((b) => (
                    <option key={b} value={b}>
                      {b}
                    </option>
                  ))}
                </Select>
              </div>
            </div>
          ))}
          {rows.length === 0 && (
            <p className="text-sm text-muted-foreground">No profiles yet. Sign in to seed demo users.</p>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Access matrix</CardTitle>
        </CardHeader>
        <CardContent className="text-sm space-y-2 text-muted-foreground">
          <p>
            <strong className="text-foreground">Pricing Clerk</strong> — enter grades/values; no cost
          </p>
          <p>
            <strong className="text-foreground">Supervisor</strong> — recheck grading/pricing; submit corrections
          </p>
          <p>
            <strong className="text-foreground">Manager</strong> — approve release, bait bale, exceptions
          </p>
          <p>
            <strong className="text-foreground">Accounts</strong> — invoices, costs, supplier balances
          </p>
          <p>
            <strong className="text-foreground">Procurement</strong> — view costs for order planning
          </p>
          <p>
            <strong className="text-foreground">Administrator</strong> — users, rules, master data
          </p>
        </CardContent>
      </Card>
    </div>
  );
}
