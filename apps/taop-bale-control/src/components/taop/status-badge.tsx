import { Badge } from "@/components/ui/badge";
import { DECISION_LABELS, type Decision } from "@/lib/taop/types";

export function StatusBadge({ status }: { status: string }) {
  const map: Record<string, "default" | "success" | "warning" | "danger" | "info"> = {
    submitted: "info",
    hold: "warning",
    approved: "success",
    released: "success",
    rejected: "danger",
  };
  return <Badge variant={map[status] ?? "default"}>{status.toUpperCase()}</Badge>;
}

export function DecisionBadge({ decision }: { decision: string | null | undefined }) {
  if (!decision) return <Badge variant="outline">—</Badge>;
  const d = decision as Decision;
  const label = DECISION_LABELS[d] ?? decision;
  const variant =
    d === "RELEASE_APPROVED"
      ? "success"
      : d === "RELEASE_APPROVED_WITH_CONTROL"
        ? "info"
        : d === "REJECT_DO_NOT_RELEASE"
          ? "danger"
          : "warning";
  return <Badge variant={variant}>{label}</Badge>;
}

export function GpBadge({ gpPct }: { gpPct: number }) {
  const variant = gpPct >= 30 ? "success" : gpPct >= 25 ? "info" : gpPct >= 20 ? "warning" : "danger";
  return <Badge variant={variant}>{gpPct.toFixed(2)}%</Badge>;
}
