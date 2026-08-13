import { createFileRoute } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { toast } from "sonner";
import { AppShell } from "@/components/taop/app-shell";
import { AuthGate } from "@/components/taop/auth-gate";
import { Button } from "@/components/ui/button";
import { Card, CardContent, CardDescription, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { listPolicies, upsertPolicy } from "@/lib/taop/server";

export const Route = createFileRoute("/policies")({
  component: PoliciesPage,
});

function PoliciesPage() {
  return (
    <AuthGate>
      <AppShell>
        <PoliciesBody />
      </AppShell>
    </AuthGate>
  );
}

function PoliciesBody() {
  const [data, setData] = useState<Awaited<ReturnType<typeof listPolicies>> | null>(null);
  const [name, setName] = useState("");
  const [shipmentRef, setShipmentRef] = useState("");
  const [itemCode, setItemCode] = useState("");
  const [strongMin, setStrongMin] = useState("30");
  const [approvedMin, setApprovedMin] = useState("25");
  const [reviewMin, setReviewMin] = useState("20");
  const [specialMin, setSpecialMin] = useState("");
  const [saving, setSaving] = useState(false);

  function reload() {
    listPolicies()
      .then(setData)
      .catch((e) => toast.error(e instanceof Error ? e.message : "Failed"));
  }

  useEffect(() => {
    reload();
  }, []);

  async function onCreate(e: React.FormEvent) {
    e.preventDefault();
    setSaving(true);
    try {
      await upsertPolicy({
        data: {
          name,
          shipmentRef: shipmentRef || undefined,
          itemCode: itemCode || undefined,
          strongMin: Number(strongMin),
          approvedMin: Number(approvedMin),
          reviewMin: Number(reviewMin),
          specialMin: specialMin ? Number(specialMin) : null,
          active: true,
        },
      });
      toast.success("Policy saved");
      setName("");
      setShipmentRef("");
      setItemCode("");
      setSpecialMin("");
      reload();
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "Failed");
    } finally {
      setSaving(false);
    }
  }

  if (!data) return <p className="text-sm text-muted-foreground animate-pulse">Loading policies…</p>;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">GP policies</h1>
        <p className="text-sm text-muted-foreground mt-1">
          Configurable release thresholds. Specific shipment rules override the default.
        </p>
      </div>

      <div className="space-y-2">
        {data.policies.map((p) => (
          <Card key={p.id}>
            <CardHeader className="pb-2">
              <CardTitle className="text-base">{p.name}</CardTitle>
              <CardDescription>
                {p.shipmentRef ? `Shipment ${p.shipmentRef}` : "All shipments"}
                {p.itemCode ? ` · Item ${p.itemCode}` : " · All items"}
                {!p.active && " · inactive"}
              </CardDescription>
            </CardHeader>
            <CardContent className="text-sm grid grid-cols-2 sm:grid-cols-4 gap-2">
              <Pill label="Strong ≥" value={`${p.strongMin}%`} />
              <Pill label="Approved ≥" value={`${p.approvedMin}%`} />
              <Pill label="Review ≥" value={`${p.reviewMin}%`} />
              <Pill label="Special min" value={p.specialMin != null ? `${p.specialMin}%` : "—"} />
            </CardContent>
          </Card>
        ))}
      </div>

      {data.canManage && (
        <Card>
          <CardHeader>
            <CardTitle>Add policy</CardTitle>
          </CardHeader>
          <CardContent>
            <form onSubmit={onCreate} className="grid sm:grid-cols-2 gap-3">
              <div className="space-y-1.5 sm:col-span-2">
                <Label>Name</Label>
                <Input value={name} onChange={(e) => setName(e.target.value)} required />
              </div>
              <div className="space-y-1.5">
                <Label>Shipment ref (optional)</Label>
                <Input value={shipmentRef} onChange={(e) => setShipmentRef(e.target.value)} />
              </div>
              <div className="space-y-1.5">
                <Label>Item code (optional)</Label>
                <Input value={itemCode} onChange={(e) => setItemCode(e.target.value)} />
              </div>
              <div className="space-y-1.5">
                <Label>Strong min %</Label>
                <Input type="number" value={strongMin} onChange={(e) => setStrongMin(e.target.value)} />
              </div>
              <div className="space-y-1.5">
                <Label>Approved min %</Label>
                <Input type="number" value={approvedMin} onChange={(e) => setApprovedMin(e.target.value)} />
              </div>
              <div className="space-y-1.5">
                <Label>Review min %</Label>
                <Input type="number" value={reviewMin} onChange={(e) => setReviewMin(e.target.value)} />
              </div>
              <div className="space-y-1.5">
                <Label>Special min % (optional)</Label>
                <Input type="number" value={specialMin} onChange={(e) => setSpecialMin(e.target.value)} />
              </div>
              <div className="sm:col-span-2">
                <Button type="submit" disabled={saving}>
                  {saving ? "Saving…" : "Create policy"}
                </Button>
              </div>
            </form>
          </CardContent>
        </Card>
      )}
    </div>
  );
}

function Pill({ label, value }: { label: string; value: string }) {
  return (
    <div className="rounded-md bg-muted/40 px-2.5 py-2">
      <div className="text-xs text-muted-foreground">{label}</div>
      <div className="font-medium tabular">{value}</div>
    </div>
  );
}
