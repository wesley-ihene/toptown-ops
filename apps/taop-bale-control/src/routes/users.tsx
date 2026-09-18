import * as AlertDialog from "@radix-ui/react-alert-dialog";
import { createFileRoute } from "@tanstack/react-router";
import { AlertTriangle, Search, UserCheck, UserX } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { toast } from "sonner";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { Badge } from "@/components/ui/badge";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Select } from "@/components/ui/select";
import {
  getMyProfile,
  listProfiles,
  setProfileActive,
  updateProfileBranch,
  updateProfileRole,
} from "@/lib/taop/server";
import { BRANCHES, ROLE_LABELS, ROLES, type AppProfile, type Role } from "@/lib/taop/types";

export const Route = createFileRoute("/users")({
  component: UsersPage,
});

type Confirmation =
  | { kind: "active"; profile: AppProfile; active: boolean }
  | { kind: "shop"; profile: AppProfile; branch: string | null };

const SHOP_NAME_ALIASES = [
  { pattern: /waigani/i, branch: "POM – Waigani" },
  { pattern: /bena\s*road/i, branch: "Goroka – Bena Road" },
  { pattern: /luvalave/i, branch: "Goroka – Luvalave" },
  { pattern: /malaita/i, branch: "Lae – Malaita Street" },
  { pattern: /5th\s*street/i, branch: "Lae – 5th Street" },
] as const;

function mismatchReason(profile: AppProfile): string | null {
  const reasons: string[] = [];
  if (profile.role === "pricing_clerk" && !profile.branch) {
    reasons.push("Pricing Clerk has no assigned shop");
  }

  const namedBranches = SHOP_NAME_ALIASES.filter(({ pattern }) =>
    pattern.test(profile.displayName),
  ).map(({ branch }) => branch);
  if (namedBranches.length === 1 && namedBranches[0] !== profile.branch) {
    reasons.push(`Name suggests ${namedBranches[0]}, assigned to ${profile.branch ?? "All shops"}`);
  } else if (
    namedBranches.length > 1 &&
    profile.branch &&
    !namedBranches.some((branch) => branch === profile.branch)
  ) {
    reasons.push(`Named shops do not match ${profile.branch}`);
  }

  return reasons.length ? reasons.join(" · ") : null;
}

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
  const [me, setMe] = useState<AppProfile | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [search, setSearch] = useState("");
  const [roleFilter, setRoleFilter] = useState("all");
  const [shopFilter, setShopFilter] = useState("all");
  const [confirmation, setConfirmation] = useState<Confirmation | null>(null);
  const [busy, setBusy] = useState(false);

  async function reload() {
    try {
      const [profiles, current] = await Promise.all([listProfiles(), getMyProfile()]);
      setRows(profiles);
      setMe(current);
      setErr(null);
    } catch (e) {
      setErr(e instanceof Error ? e.message : "Failed to load users");
    }
  }

  useEffect(() => {
    void reload();
  }, []);

  const visibleRows = useMemo(() => {
    const query = search.trim().toLocaleLowerCase();
    return rows.filter((profile) => {
      const matchesSearch =
        !query ||
        profile.displayName.toLocaleLowerCase().includes(query) ||
        profile.email.toLocaleLowerCase().includes(query);
      const matchesRole = roleFilter === "all" || profile.role === roleFilter;
      const matchesShop =
        shopFilter === "all" ||
        (shopFilter === "unassigned" ? profile.branch === null : profile.branch === shopFilter);
      return matchesSearch && matchesRole && matchesShop;
    });
  }, [rows, roleFilter, search, shopFilter]);

  async function confirmChange() {
    if (!confirmation) return;
    setBusy(true);
    try {
      if (confirmation.kind === "active") {
        await setProfileActive({
          data: {
            userId: confirmation.profile.userId,
            active: confirmation.active,
          },
        });
        toast.success(confirmation.active ? "User reactivated" : "User deactivated");
      } else {
        await updateProfileBranch({
          data: {
            userId: confirmation.profile.userId,
            branch: confirmation.branch,
          },
        });
        toast.success("Shop updated");
      }
      setConfirmation(null);
      await reload();
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "Update failed");
    } finally {
      setBusy(false);
    }
  }

  if (err) return <p className="text-sm text-danger">{err}</p>;

  const isAdministrator = me?.role === "administrator";

  return (
    <div className="space-y-6">
      <div className="flex flex-col gap-3 sm:flex-row sm:items-end sm:justify-between">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Users & permissions</h1>
          <p className="text-sm text-muted-foreground mt-1">
            Manage access, role and shop attribution without deleting historical records.
          </p>
        </div>
        <div className="flex gap-2 text-xs">
          <Badge variant="success">{rows.filter((row) => row.active).length} active</Badge>
          <Badge variant="outline">{rows.filter((row) => !row.active).length} inactive</Badge>
        </div>
      </div>

      <Card>
        <CardHeader>
          <CardTitle>Profiles</CardTitle>
          <CardDescription>
            Role controls workflow access. Shop controls where a staff member appears in the Pricer
            list. Only Administrators can deactivate or reactivate access.
          </CardDescription>
        </CardHeader>
        <CardContent className="space-y-4">
          <div className="grid gap-2 md:grid-cols-[minmax(14rem,1fr)_12rem_15rem]">
            <label className="relative">
              <span className="sr-only">Search users</span>
              <Search className="pointer-events-none absolute left-3 top-3.5 h-4 w-4 text-muted-foreground" />
              <Input
                value={search}
                onChange={(event) => setSearch(event.target.value)}
                placeholder="Search name or email…"
                className="pl-9"
              />
            </label>
            <Select
              aria-label="Filter by role"
              value={roleFilter}
              onChange={(event) => setRoleFilter(event.target.value)}
            >
              <option value="all">All roles</option>
              {ROLES.map((role) => (
                <option key={role} value={role}>
                  {ROLE_LABELS[role]}
                </option>
              ))}
            </Select>
            <Select
              aria-label="Filter by shop"
              value={shopFilter}
              onChange={(event) => setShopFilter(event.target.value)}
            >
              <option value="all">All shop assignments</option>
              <option value="unassigned">All shops / unassigned</option>
              {BRANCHES.map((branch) => (
                <option key={branch} value={branch}>
                  {branch}
                </option>
              ))}
            </Select>
          </div>

          <div className="space-y-3">
            {visibleRows.map((profile) => {
              const mismatch = mismatchReason(profile);
              return (
                <div
                  key={profile.userId}
                  className={`rounded-lg border p-3 ${
                    profile.active ? "border-border" : "border-border bg-muted/20 opacity-80"
                  }`}
                >
                  <div className="flex flex-col gap-4 xl:flex-row xl:items-center xl:justify-between">
                    <div className="min-w-0">
                      <div className="flex flex-wrap items-center gap-2">
                        <span className="font-medium text-sm">{profile.displayName}</span>
                        <Badge variant={profile.active ? "success" : "outline"}>
                          {profile.active ? "Active" : "Inactive"}
                        </Badge>
                        {mismatch && (
                          <Badge variant="warning" className="gap-1">
                            <AlertTriangle className="h-3 w-3" /> Mismatch
                          </Badge>
                        )}
                      </div>
                      <div className="mt-1 truncate text-xs text-muted-foreground">
                        {profile.email}
                      </div>
                      {mismatch && <p className="mt-2 text-xs text-warning">{mismatch}</p>}
                    </div>

                    <div className="grid gap-2 sm:grid-cols-[11rem_15rem_auto] xl:shrink-0">
                      <Select
                        aria-label={`Role for ${profile.displayName}`}
                        value={profile.role}
                        onChange={async (event) => {
                          try {
                            await updateProfileRole({
                              data: {
                                userId: profile.userId,
                                role: event.target.value as Role,
                              },
                            });
                            toast.success("Role updated");
                            await reload();
                          } catch (error) {
                            toast.error(error instanceof Error ? error.message : "Update failed");
                          }
                        }}
                      >
                        {ROLES.map((role) => (
                          <option key={role} value={role}>
                            {ROLE_LABELS[role]}
                          </option>
                        ))}
                      </Select>
                      <Select
                        aria-label={`Shop for ${profile.displayName}`}
                        value={profile.branch ?? ""}
                        onChange={(event) => {
                          const branch = event.target.value || null;
                          if (branch !== profile.branch) {
                            setConfirmation({ kind: "shop", profile, branch });
                          }
                        }}
                      >
                        <option value="">All shops</option>
                        {BRANCHES.map((branch) => (
                          <option key={branch} value={branch}>
                            {branch}
                          </option>
                        ))}
                      </Select>
                      {isAdministrator &&
                        (profile.active ? (
                          <Button
                            variant="danger"
                            size="sm"
                            disabled={profile.userId === me.userId}
                            title={
                              profile.userId === me.userId
                                ? "You cannot deactivate yourself"
                                : undefined
                            }
                            onClick={() =>
                              setConfirmation({ kind: "active", profile, active: false })
                            }
                          >
                            <UserX className="h-4 w-4" />
                            {profile.userId === me.userId ? "Current user" : "Deactivate"}
                          </Button>
                        ) : (
                          <Button
                            variant="success"
                            size="sm"
                            onClick={() =>
                              setConfirmation({ kind: "active", profile, active: true })
                            }
                          >
                            <UserCheck className="h-4 w-4" /> Reactivate
                          </Button>
                        ))}
                    </div>
                  </div>
                </div>
              );
            })}
          </div>

          {visibleRows.length === 0 && (
            <p className="rounded-lg border border-dashed border-border p-6 text-center text-sm text-muted-foreground">
              No profiles match these filters.
            </p>
          )}
        </CardContent>
      </Card>

      <Card>
        <CardHeader>
          <CardTitle>Access matrix</CardTitle>
        </CardHeader>
        <CardContent className="text-sm space-y-2 text-muted-foreground">
          <p>
            <strong className="text-foreground">Pricing Clerk</strong> — enter grades/values; no
            cost
          </p>
          <p>
            <strong className="text-foreground">Supervisor</strong> — recheck grading/pricing;
            submit corrections
          </p>
          <p>
            <strong className="text-foreground">Manager</strong> — approve release, bait bale,
            exceptions
          </p>
          <p>
            <strong className="text-foreground">Accounts</strong> — invoices, costs, supplier
            balances
          </p>
          <p>
            <strong className="text-foreground">Procurement</strong> — view costs for order planning
          </p>
          <p>
            <strong className="text-foreground">Administrator</strong> — users, rules, master data
          </p>
        </CardContent>
      </Card>

      <ConfirmationDialog
        confirmation={confirmation}
        busy={busy}
        onCancel={() => setConfirmation(null)}
        onConfirm={() => void confirmChange()}
      />
    </div>
  );
}

function ConfirmationDialog({
  confirmation,
  busy,
  onCancel,
  onConfirm,
}: {
  confirmation: Confirmation | null;
  busy: boolean;
  onCancel: () => void;
  onConfirm: () => void;
}) {
  const isShop = confirmation?.kind === "shop";
  const isReactivation = confirmation?.kind === "active" && confirmation.active;
  const title = isShop
    ? "Confirm shop change"
    : isReactivation
      ? "Reactivate this user?"
      : "Deactivate this user?";

  return (
    <AlertDialog.Root
      open={confirmation !== null}
      onOpenChange={(open) => {
        if (!open && !busy) onCancel();
      }}
    >
      <AlertDialog.Portal>
        <AlertDialog.Overlay className="fixed inset-0 z-50 bg-black/70 backdrop-blur-sm" />
        <AlertDialog.Content className="fixed left-1/2 top-1/2 z-50 w-[calc(100%-2rem)] max-w-md -translate-x-1/2 -translate-y-1/2 rounded-xl border border-border bg-card p-6 shadow-2xl">
          <AlertDialog.Title className="text-lg font-semibold">{title}</AlertDialog.Title>
          <AlertDialog.Description className="mt-2 text-sm leading-6 text-muted-foreground">
            {confirmation?.kind === "shop" ? (
              <>
                Move <strong className="text-foreground">{confirmation.profile.displayName}</strong>{" "}
                to <strong className="text-foreground">{confirmation.branch ?? "All shops"}</strong>
                ? Pricing will now be attributed to the new shop.
              </>
            ) : confirmation?.kind === "active" && confirmation.active ? (
              <>
                <strong className="text-foreground">{confirmation.profile.displayName}</strong> will
                regain access and return to eligible Pricer lists for their assigned shop.
              </>
            ) : confirmation?.kind === "active" ? (
              <>
                <strong className="text-foreground">{confirmation.profile.displayName}</strong> will
                lose access and be removed from Pricer lists. Historical bale records will remain
                unchanged.
              </>
            ) : null}
          </AlertDialog.Description>
          <div className="mt-6 flex justify-end gap-2">
            <AlertDialog.Cancel asChild>
              <Button variant="outline" disabled={busy}>
                Cancel
              </Button>
            </AlertDialog.Cancel>
            <AlertDialog.Action asChild>
              <Button
                variant={isShop ? "default" : isReactivation ? "success" : "danger"}
                disabled={busy}
                onClick={(event) => {
                  event.preventDefault();
                  onConfirm();
                }}
              >
                {busy
                  ? "Saving…"
                  : isShop
                    ? "Confirm shop"
                    : isReactivation
                      ? "Reactivate"
                      : "Deactivate"}
              </Button>
            </AlertDialog.Action>
          </div>
        </AlertDialog.Content>
      </AlertDialog.Portal>
    </AlertDialog.Root>
  );
}
