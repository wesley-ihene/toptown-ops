"""Read-only sick-leave policy loading and attendance aggregation."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import json
from pathlib import Path
from typing import Any

import yaml

from .db import CaptureStore


@dataclass(frozen=True, slots=True)
class SickLeavePolicy:
    """Configured thresholds for the advisory sick-leave counter."""

    annual_sick_allowance: int
    leave_year: str
    approaching_threshold: int


def load_sick_leave_policy(repo_root: str | Path) -> SickLeavePolicy:
    """Load and validate the leave policy without silent defaults."""

    path = Path(repo_root) / "config" / "leave.yaml"
    payload = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(payload, dict):
        raise ValueError("config/leave.yaml must contain a mapping.")
    try:
        allowance = int(payload["annual_sick_allowance"])
        approaching = int(payload["approaching_threshold"])
        leave_year = str(payload["leave_year"]).strip().casefold()
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("config/leave.yaml has invalid sick-leave policy values.") from exc
    if allowance <= 0 or approaching < 0:
        raise ValueError("Sick-leave allowance must be positive and the approaching threshold non-negative.")
    if leave_year != "calendar":
        raise ValueError("Only calendar leave years are currently supported.")
    return SickLeavePolicy(
        annual_sick_allowance=allowance,
        leave_year=leave_year,
        approaching_threshold=approaching,
    )


def sick_leave_summary(
    store: CaptureStore,
    *,
    policy: SickLeavePolicy,
    as_of: date | None = None,
    branch: str | None = None,
) -> list[dict[str, Any]]:
    """Count current-version sick attendance for active staff without writing data."""

    as_of = as_of or date.today()
    year_start = date(as_of.year, 1, 1).isoformat()
    through_date = as_of.isoformat()
    params: list[Any] = [year_start, through_date]
    branch_clause = ""
    if branch:
        branch_clause = " AND branch=?"
        params.append(branch)

    with store.connect() as connection:
        staff_rows = connection.execute(
            "SELECT full_name,branch,employment_status,employee_number FROM staff "
            "WHERE is_active=1" + branch_clause + " ORDER BY branch,full_name COLLATE NOCASE",
            params[2:],
        ).fetchall()
        attendance_rows = connection.execute(
            "SELECT r.branch,r.report_date,l.payload_json FROM reports r "
            "JOIN report_lines l ON l.report_id=r.report_id "
            "WHERE r.report_type='hr_attendance' AND r.report_date BETWEEN ? AND ? "
            "AND NOT EXISTS (SELECT 1 FROM reports n WHERE n.supersedes_report_id=r.report_id)"
            + (" AND r.branch=?" if branch else "")
            + " ORDER BY r.branch,r.report_date,l.sequence_no",
            params,
        ).fetchall()

    sick_days: dict[tuple[str, str], dict[str, bool]] = {}
    for row in attendance_rows:
        try:
            line = json.loads(row["payload_json"])
        except (TypeError, json.JSONDecodeError):
            continue
        if not isinstance(line, dict) or line.get("status") != "sick":
            continue
        staff_name = str(line.get("staff_name") or "").strip()
        if not staff_name:
            continue
        identity = (str(row["branch"]), staff_name.casefold())
        # Attendance is one line per person/day. The mapping also prevents a
        # malformed duplicate line from inflating a day count.
        sick_days.setdefault(identity, {})[str(row["report_date"])] = (
            line.get("certificate_sighted") is True
        )

    result = []
    for person in staff_rows:
        identity = (str(person["branch"]), str(person["full_name"]).casefold())
        days = sick_days.get(identity, {})
        used = len(days)
        certified = sum(1 for sighted in days.values() if sighted)
        employment_status = str(person["employment_status"])
        result.append(
            {
                "full_name": str(person["full_name"]),
                "branch": str(person["branch"]),
                "employee_number": person["employee_number"],
                "employment_status": employment_status,
                "sick_days_ytd": used,
                "sick_days_month": sum(
                    1 for report_date in days if report_date.startswith(f"{as_of.year:04d}-{as_of.month:02d}-")
                ),
                "sick_days_certified": certified,
                "sick_days_uncertified": used - certified,
                "allowance": policy.annual_sick_allowance,
                "flag": _sick_leave_flag(used, employment_status, policy),
            }
        )

    priority = {"probation_review": 0, "entitlement_used": 1, "approaching": 2, "ok": 3}
    return sorted(
        result,
        key=lambda row: (row["branch"], priority[row["flag"]], row["full_name"].casefold()),
    )


def _sick_leave_flag(used: int, employment_status: str, policy: SickLeavePolicy) -> str:
    if used >= policy.annual_sick_allowance:
        return "probation_review" if employment_status == "probation" else "entitlement_used"
    if used >= policy.approaching_threshold:
        return "approaching"
    return "ok"
