import { Link, useRouterState } from "@tanstack/react-router";
import {
  Boxes,
  ClipboardList,
  FileText,
  LayoutDashboard,
  Menu,
  Scale,
  ScrollText,
  Shield,
  Users,
  Warehouse,
  X,
} from "lucide-react";
import { useEffect, useState, type ReactNode } from "react";
import { UserButton } from "@/lib/auth/gates";
import { useCurrentUserState } from "@/lib/auth/use-current-user";
import { bootstrapTaop, getMyProfile } from "@/lib/taop/server";
import { ROLE_LABELS, type AppProfile, type Role } from "@/lib/taop/types";
import { cn } from "@/lib/utils";
import { Button } from "@/components/ui/button";

type NavItem = {
  to: string;
  label: string;
  icon: React.ComponentType<{ className?: string }>;
  roles?: Role[];
};

const NAV: NavItem[] = [
  { to: "/", label: "Dashboard", icon: LayoutDashboard },
  { to: "/invoices", label: "Invoices & Cost", icon: FileText },
  {
    to: "/stock",
    label: "Stock & Transfers",
    icon: Warehouse,
    roles: ["accounts", "procurement", "manager", "administrator"],
  },
  { to: "/bales", label: "Bales", icon: Boxes },
  { to: "/bales/new", label: "Process Bale", icon: ClipboardList },
  { to: "/approvals", label: "Approvals", icon: Shield },
  { to: "/policies", label: "GP Policies", icon: Scale },
  { to: "/audit", label: "Audit Log", icon: ScrollText },
  { to: "/users", label: "Users", icon: Users, roles: ["administrator", "manager"] },
];

function isActivePath(pathname: string, to: string): boolean {
  if (to === "/") return pathname === "/";
  if (to === "/bales") return pathname === "/bales" || /^\/bales\/\d+/.test(pathname);
  if (to === "/invoices") return pathname === "/invoices" || /^\/invoices\/\d+/.test(pathname);
  return pathname === to || pathname.startsWith(`${to}/`);
}

export function AppShell({ children }: { children: ReactNode }) {
  const { user, isPending } = useCurrentUserState();
  const [profile, setProfile] = useState<AppProfile | null>(null);
  const [ready, setReady] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [open, setOpen] = useState(false);
  const pathname = useRouterState({ select: (s) => s.location.pathname });

  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        await bootstrapTaop();
        if (!cancelled) setReady(true);
      } catch (e) {
        if (!cancelled) setError(e instanceof Error ? e.message : "Bootstrap failed");
      }
    })();
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    if (!user || !ready) return;
    let cancelled = false;
    getMyProfile()
      .then((p) => {
        if (!cancelled) setProfile(p);
      })
      .catch((e) => {
        if (!cancelled) setError(e instanceof Error ? e.message : "Profile load failed");
      });
    return () => {
      cancelled = true;
    };
  }, [user, ready]);

  if (isPending || !ready) {
    return (
      <div className="min-h-dvh grid place-items-center bg-background">
        <div className="text-sm text-muted-foreground animate-pulse">Loading TAOP Bale Control…</div>
      </div>
    );
  }

  if (error) {
    return (
      <div className="min-h-dvh grid place-items-center p-6">
        <div className="max-w-md rounded-xl border border-danger/30 bg-card p-6 text-sm">
          <p className="font-semibold text-danger">Unable to start control system</p>
          <p className="mt-2 text-muted-foreground">{error}</p>
        </div>
      </div>
    );
  }

  const role = profile?.role;
  const nav = NAV.filter((n) => !n.roles || (role && n.roles.includes(role)));

  return (
    <div className="min-h-dvh flex bg-background">
      <aside className="hidden lg:flex w-60 shrink-0 flex-col border-r border-border bg-card">
        <div className="p-5 border-b border-border">
          <div className="text-xs font-medium tracking-widest text-primary uppercase">TAOP</div>
          <div className="text-lg font-semibold tracking-tight">Bale Control</div>
          <p className="text-xs text-muted-foreground mt-1">Operational governance</p>
        </div>
        <nav className="flex-1 p-3 space-y-1">
          {nav.map((item) => {
            const active = isActivePath(pathname, item.to);
            const Icon = item.icon;
            return (
              <Link
                key={item.to}
                to={item.to}
                className={cn(
                  "flex items-center gap-3 rounded-lg px-3 py-2.5 text-sm transition-colors min-h-11",
                  active
                    ? "bg-primary/10 text-primary"
                    : "text-muted-foreground hover:bg-accent hover:text-foreground",
                )}
              >
                <Icon className="h-4 w-4 shrink-0" />
                {item.label}
              </Link>
            );
          })}
        </nav>
        {profile && (
          <div className="p-4 border-t border-border text-xs text-muted-foreground">
            <div className="font-medium text-foreground">{profile.displayName}</div>
            <div>{ROLE_LABELS[profile.role]}</div>
            {!["manager", "accounts", "procurement", "administrator"].includes(profile.role) && (
              <div className="mt-2 text-[11px] text-warning">Cost data hidden for this role</div>
            )}
          </div>
        )}
      </aside>

      <div className="flex-1 flex flex-col min-w-0">
        <header className="sticky top-0 z-30 flex items-center gap-3 border-b border-border bg-background/90 backdrop-blur px-4 py-3 lg:px-6">
          <Button
            variant="ghost"
            size="icon"
            className="lg:hidden"
            onClick={() => setOpen((v) => !v)}
            aria-label="Menu"
          >
            {open ? <X className="h-5 w-5" /> : <Menu className="h-5 w-5" />}
          </Button>
          <div className="lg:hidden">
            <div className="text-sm font-semibold">TAOP Bale Control</div>
          </div>
          <div className="ml-auto flex items-center gap-3">
            {profile && (
              <span className="hidden sm:inline text-xs text-muted-foreground">
                {ROLE_LABELS[profile.role]}
              </span>
            )}
            <UserButton />
          </div>
        </header>

        {open && (
          <div className="lg:hidden border-b border-border bg-card p-3 space-y-1">
            {nav.map((item) => {
              const Icon = item.icon;
              const active = isActivePath(pathname, item.to);
              return (
                <Link
                  key={item.to}
                  to={item.to}
                  onClick={() => setOpen(false)}
                  className={cn(
                    "flex items-center gap-3 rounded-lg px-3 py-3 text-sm min-h-11",
                    active ? "bg-primary/10 text-primary" : "text-muted-foreground",
                  )}
                >
                  <Icon className="h-4 w-4" />
                  {item.label}
                </Link>
              );
            })}
          </div>
        )}

        <main className="flex-1 p-4 lg:p-6 max-w-7xl w-full mx-auto">{children}</main>
      </div>
    </div>
  );
}
