#!/usr/bin/env python3
"""Produce a read-only attendance facts sheet for Able Payroll."""

from __future__ import annotations

import argparse
import csv
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import sqlite3
import sys
from typing import Any, Sequence

from packages.common.paths import REPO_ROOT
from scripts.capture_reporting import (
    ReportingError,
    capture_database_path,
    configured_branches,
    readonly_capture_connection,
)


ATTENDANCE_STATUSES = (
    "present",
    "late",
    "absent_with_notice",
    "absent_without_notice",
    "on_suspension",
    "sick",
    "leave",
    "off",
    "absent",
)
CSV_COLUMNS = (
    "row_type",
    "period_start",
    "period_end",
    "branch",
    "staff_id",
    "employee_number",
    "staff_name",
    "role",
    "employment_status",
    *(f"{status}_days" for status in ATTENDANCE_STATUSES),
    "sick_certified_days",
    "sick_uncertified_days",
    "branch_labour_hours",
    "sales_reports_filed",
    "missing_attendance_day_count",
    "missing_attendance_dates",
)


def date_range(start: date, end: date) -> list[date]:
    """Return every calendar date in an inclusive range."""

    if end < start:
        raise ReportingError("--end must be on or after --start.")
    return [start + timedelta(days=offset) for offset in range((end - start).days + 1)]


def build_summary_rows(
    connection: sqlite3.Connection,
    *,
    branches: Sequence[str],
    start: date,
    end: date,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Build staff facts and branch totals from current capture report versions."""

    period_dates = date_range(start, end)
    staff = _active_staff(connection, branches)
    attendance_reports = _current_attendance_reports(connection, start, end)
    filed_attendance = {
        (str(row["branch"]), str(row["report_date"])) for row in attendance_reports
    }

    by_identity: dict[tuple[str, str], dict[str, Any]] = {}
    staff_rows: list[dict[str, Any]] = []
    for person in staff:
        row: dict[str, Any] = {
            "row_type": "staff",
            "period_start": start.isoformat(),
            "period_end": end.isoformat(),
            "branch": str(person["branch"]),
            "staff_id": str(person["staff_id"]),
            "employee_number": person["employee_number"] or "",
            "staff_name": str(person["full_name"]),
            "role": person["role"] or "",
            "employment_status": str(person["employment_status"]),
            **{f"{status}_days": 0 for status in ATTENDANCE_STATUSES},
            "sick_certified_days": 0,
            "sick_uncertified_days": 0,
            "branch_labour_hours": "",
            "sales_reports_filed": "",
            "missing_attendance_day_count": "",
            "missing_attendance_dates": "",
        }
        identity = (str(person["branch"]), str(person["full_name"]).strip().casefold())
        by_identity[identity] = row
        staff_rows.append(row)

    seen_staff_days: set[tuple[str, str, str]] = set()
    for report in attendance_reports:
        branch = str(report["branch"])
        report_date = str(report["report_date"])
        for line in _report_lines(connection, str(report["report_id"])):
            staff_name = str(line.get("staff_name") or "").strip()
            status = str(line.get("status") or "").strip().casefold()
            if status not in ATTENDANCE_STATUSES:
                raise ReportingError(
                    f"Unsupported attendance status {status!r} in report {report['report_id']}."
                )
            row = by_identity.get((branch, staff_name.casefold()))
            if row is None:
                continue
            staff_day = (branch, report_date, staff_name.casefold())
            if staff_day in seen_staff_days:
                raise ReportingError(
                    f"Duplicate attendance line for {staff_name} on {report_date} ({branch})."
                )
            seen_staff_days.add(staff_day)
            row[f"{status}_days"] += 1
            if status == "sick":
                split = (
                    "sick_certified_days"
                    if line.get("certificate_sighted") is True
                    else "sick_uncertified_days"
                )
                row[split] += 1

    labour_hours, sales_counts = _branch_labour_hours(connection, branches, start, end)
    branch_rows: list[dict[str, Any]] = []
    for branch in branches:
        missing = [
            day.isoformat()
            for day in period_dates
            if (branch, day.isoformat()) not in filed_attendance
        ]
        branch_rows.append(
            {
                "row_type": "branch_summary",
                "period_start": start.isoformat(),
                "period_end": end.isoformat(),
                "branch": branch,
                "staff_id": "",
                "employee_number": "",
                "staff_name": "",
                "role": "",
                "employment_status": "",
                **{f"{status}_days": "" for status in ATTENDANCE_STATUSES},
                "sick_certified_days": "",
                "sick_uncertified_days": "",
                "branch_labour_hours": _decimal_text(labour_hours[branch]),
                "sales_reports_filed": sales_counts[branch],
                "missing_attendance_day_count": len(missing),
                "missing_attendance_dates": ";".join(missing),
            }
        )
    return staff_rows, branch_rows


def _active_staff(
    connection: sqlite3.Connection, branches: Sequence[str]
) -> list[sqlite3.Row]:
    rows = list(
        connection.execute(
            "SELECT staff_id,full_name,branch,role,employee_number,employment_status "
            "FROM staff WHERE is_active=1 ORDER BY branch,full_name COLLATE NOCASE"
        )
    )
    configured = set(branches)
    unknown = sorted({str(row["branch"]) for row in rows if row["branch"] not in configured})
    if unknown:
        raise ReportingError(
            "Active staff use unconfigured branch slug(s): " + ", ".join(unknown) + "."
        )
    return rows


def _current_attendance_reports(
    connection: sqlite3.Connection, start: date, end: date
) -> list[sqlite3.Row]:
    return list(
        connection.execute(
            "SELECT r.report_id,r.branch,r.report_date FROM reports r "
            "WHERE r.report_type='hr_attendance' AND r.report_date BETWEEN ? AND ? "
            "AND NOT EXISTS (SELECT 1 FROM reports n WHERE n.supersedes_report_id=r.report_id) "
            "ORDER BY r.branch,r.report_date",
            (start.isoformat(), end.isoformat()),
        )
    )


def _report_lines(connection: sqlite3.Connection, report_id: str) -> list[dict[str, Any]]:
    result = []
    for row in connection.execute(
        "SELECT payload_json FROM report_lines WHERE report_id=? ORDER BY sequence_no",
        (report_id,),
    ):
        try:
            payload = json.loads(row["payload_json"])
        except (TypeError, json.JSONDecodeError) as exc:
            raise ReportingError(f"Invalid report line JSON in report {report_id}.") from exc
        if not isinstance(payload, dict):
            raise ReportingError(f"Invalid report line payload in report {report_id}.")
        result.append(payload)
    return result


def _branch_labour_hours(
    connection: sqlite3.Connection,
    branches: Sequence[str],
    start: date,
    end: date,
) -> tuple[dict[str, Decimal], dict[str, int]]:
    totals = {branch: Decimal("0") for branch in branches}
    counts = {branch: 0 for branch in branches}
    rows = connection.execute(
        "SELECT r.report_id,r.branch,r.metrics_json FROM reports r "
        "WHERE r.report_type='sales_income' AND r.report_date BETWEEN ? AND ? "
        "AND NOT EXISTS (SELECT 1 FROM reports n WHERE n.supersedes_report_id=r.report_id) "
        "ORDER BY r.branch,r.report_date",
        (start.isoformat(), end.isoformat()),
    )
    for row in rows:
        branch = str(row["branch"])
        if branch not in totals:
            continue
        try:
            metrics = json.loads(row["metrics_json"])
            value = Decimal(str(metrics["labour_hours"]))
        except (KeyError, TypeError, json.JSONDecodeError, InvalidOperation) as exc:
            raise ReportingError(
                f"Invalid labour_hours in sales report {row['report_id']}."
            ) from exc
        if not value.is_finite() or value < 0:
            raise ReportingError(f"Invalid labour_hours in sales report {row['report_id']}.")
        totals[branch] += value
        counts[branch] += 1
    return totals, counts


def _decimal_text(value: Decimal) -> str:
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def write_csv(
    path: str | Path,
    staff_rows: Sequence[dict[str, Any]],
    branch_rows: Sequence[dict[str, Any]],
) -> Path:
    """Write the staff and branch sections to one machine-readable CSV."""

    output = Path(path)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=CSV_COLUMNS, extrasaction="raise")
        writer.writeheader()
        writer.writerows((*staff_rows, *branch_rows))
    return output


def _iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must use YYYY-MM-DD") from exc


def default_output_path(start: date, end: date, repo_root: str | Path = REPO_ROOT) -> Path:
    return (
        Path(repo_root)
        / "reports"
        / "payroll"
        / f"pay_period_{start.isoformat()}_to_{end.isoformat()}.csv"
    )


def main(argv: list[str] | None = None, *, repo_root: str | Path = REPO_ROOT) -> int:
    parser = argparse.ArgumentParser(description="Build an Able Payroll attendance facts sheet.")
    parser.add_argument("--start", required=True, type=_iso_date, help="Inclusive start date.")
    parser.add_argument("--end", required=True, type=_iso_date, help="Inclusive end date.")
    parser.add_argument("--out", help="CSV output path.")
    args = parser.parse_args(argv)

    try:
        date_range(args.start, args.end)
        branches = configured_branches(repo_root)
        with readonly_capture_connection(
            capture_database_path(repo_root),
            required_tables=("reports", "report_lines", "staff"),
        ) as connection:
            staff_rows, branch_rows = build_summary_rows(
                connection, branches=branches, start=args.start, end=args.end
            )
        output = write_csv(
            args.out or default_output_path(args.start, args.end, repo_root),
            staff_rows,
            branch_rows,
        )
    except (OSError, ReportingError) as exc:
        print(f"ERROR: {exc}")
        return 2

    print(f"Pay-period facts written: {output}")
    print(f"Staff rows: {len(staff_rows)}; branch summaries: {len(branch_rows)}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
