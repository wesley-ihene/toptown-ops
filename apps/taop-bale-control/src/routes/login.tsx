import { createFileRoute, useNavigate } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { authClient } from "@/lib/auth/client";
import { useCurrentUserState } from "@/lib/auth/use-current-user";
import { bootstrapTaop } from "@/lib/taop/server";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { toast } from "sonner";

export const Route = createFileRoute("/login")({
  component: LoginPage,
});

function LoginPage() {
  const { user, isPending } = useCurrentUserState();
  const navigate = useNavigate();
  const [email, setEmail] = useState("");
  const [password, setPassword] = useState("");
  const [loading, setLoading] = useState(false);
  const [booted, setBooted] = useState(false);

  useEffect(() => {
    bootstrapTaop()
      .then(() => setBooted(true))
      .catch(() => setBooted(true));
  }, []);

  useEffect(() => {
    if (!isPending && user) navigate({ to: "/" });
  }, [user, isPending, navigate]);

  async function doEmailSignIn(e?: React.FormEvent) {
    e?.preventDefault();
    setLoading(true);
    try {
      if (!booted) await bootstrapTaop();
      const { error } = await authClient.signIn.email({ email, password });
      if (error) throw new Error(error.message ?? "Sign-in failed");
      toast.success("Signed in");
      navigate({ to: "/" });
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Sign-in failed");
    } finally {
      setLoading(false);
    }
  }

  if (isPending) {
    return (
      <div className="min-h-dvh grid place-items-center">
        <p className="text-sm text-muted-foreground animate-pulse">Checking session…</p>
      </div>
    );
  }

  return (
    <div className="min-h-dvh grid place-items-center p-4 bg-background">
      <div className="w-full max-w-md space-y-4">
        <div className="text-center space-y-1">
          <p className="text-xs font-medium tracking-widest text-primary uppercase">TAOP</p>
          <h1 className="text-2xl font-semibold tracking-tight">Bale Control</h1>
          <p className="text-sm text-muted-foreground">
            Invoice-linked cost · GP governance · Release approval
          </p>
        </div>

        <Card>
          <CardHeader>
            <CardTitle>Sign in</CardTitle>
            <CardDescription>
              Role-based access. Pricing clerks never see supplier cost.
            </CardDescription>
          </CardHeader>
          <CardContent className="space-y-4">
            <form onSubmit={doEmailSignIn} className="space-y-3">
              <div className="space-y-1.5">
                <Label htmlFor="email">Email</Label>
                <Input
                  id="email"
                  type="email"
                  autoComplete="username"
                  value={email}
                  onChange={(e) => setEmail(e.target.value)}
                  required
                />
              </div>
              <div className="space-y-1.5">
                <Label htmlFor="password">Password</Label>
                <Input
                  id="password"
                  type="password"
                  autoComplete="current-password"
                  value={password}
                  onChange={(e) => setPassword(e.target.value)}
                  required
                />
              </div>
              <Button type="submit" className="w-full" disabled={loading}>
                {loading ? "Signing in…" : "Sign in"}
              </Button>
            </form>
          </CardContent>
        </Card>

        <p className="text-center text-[11px] text-muted-foreground">
          Access is issued by the administrator. Contact management for an account.
        </p>
      </div>
    </div>
  );
}
