#!/usr/bin/env python3
"""Report daily capture completeness without modifying capture data."""

from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
import sqlite3
import sys
from typing import Sequence

from packages.common.paths import REPO_ROOT
from scripts.capture_reporting import (
    ReportingError,
    capture_database_path,
    configured_branches,
    readonly_capture_connection,
)


PNG_TIMEZONE = timezone(timedelta(hours=10))
EXPECTED_REPORT_TYPES = (
    "hr_attendance",
    "sales_income",
    "supervisor_control",
    "hr_performance",
    "pricing_stock_release",
)


def yesterday_in_png(now: datetime | None = None) -> date:
    """Return yesterday's date in Papua New Guinea time (UTC+10)."""

    instant = now or datetime.now(timezone.utc)
    if instant.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return instant.astimezone(PNG_TIMEZONE).date() - timedelta(days=1)


def filed_reports_for_date(
    connection: sqlite3.Connection,
    *,
    report_date: date,
    branches: Sequence[str],
) -> set[tuple[str, str]]:
    """Return current report type/branch pairs filed for one date."""

    if not branches:
        return set()
    branch_marks = ",".join("?" for _ in branches)
    type_marks = ",".join("?" for _ in EXPECTED_REPORT_TYPES)
    rows = connection.execute(
        "SELECT DISTINCT r.branch,r.report_type FROM reports r "
        f"WHERE r.report_date=? AND r.branch IN ({branch_marks}) "
        f"AND r.report_type IN ({type_marks}) "
        "AND NOT EXISTS (SELECT 1 FROM reports n WHERE n.supersedes_report_id=r.report_id)",
        (report_date.isoformat(), *branches, *EXPECTED_REPORT_TYPES),
    )
    return {(str(row["branch"]), str(row["report_type"])) for row in rows}


def render_completeness(
    report_date: date,
    branches: Sequence[str],
    filed: set[tuple[str, str]],
) -> tuple[str, list[str]]:
    """Render the daily human-readable report and return missing attendance branches."""

    lines = [
        f"Attendance completeness — {report_date.isoformat()} (PNG)",
        "hr_attendance is PAYROLL-CRITICAL",
        "",
    ]
    missing_attendance: list[str] = []
    for branch in branches:
        statuses = []
        for report_type in EXPECTED_REPORT_TYPES:
            status = "✅ filed" if (branch, report_type) in filed else "❌ MISSING"
            label = (
                f"{report_type} [PAYROLL-CRITICAL]"
                if report_type == "hr_attendance"
                else report_type
            )
            statuses.append(f"{label}: {status}")
        if (branch, "hr_attendance") not in filed:
            missing_attendance.append(branch)
        lines.append(f"{branch}: " + " | ".join(statuses))

    complete = len(branches) - len(missing_attendance)
    if missing_attendance:
        suffix = "MISSING: " + ", ".join(missing_attendance)
    else:
        suffix = "all branches filed"
    lines.extend(("", f"Attendance complete: {complete}/{len(branches)} branches — {suffix}"))
    return "\n".join(lines) + "\n", missing_attendance


def write_logs(output: str, report_date: date, *, repo_root: str | Path = REPO_ROOT) -> None:
    """Write the dated and latest completeness logs."""

    directory = Path(repo_root) / "reports" / "completeness"
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{report_date.isoformat()}.log").write_text(output, encoding="utf-8")
    (directory / "latest.log").write_text(output, encoding="utf-8")


def _iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must use YYYY-MM-DD") from exc


def main(
    argv: list[str] | None = None,
    *,
    repo_root: str | Path = REPO_ROOT,
    now: datetime | None = None,
) -> int:
    parser = argparse.ArgumentParser(description="Check daily capture report completeness.")
    parser.add_argument("--date", type=_iso_date, help="Report date (default: yesterday in PNG).")
    args = parser.parse_args(argv)
    report_date = args.date or yesterday_in_png(now)

    try:
        branches = configured_branches(repo_root, active_on=report_date)
        with readonly_capture_connection(capture_database_path(repo_root)) as connection:
            filed = filed_reports_for_date(
                connection, report_date=report_date, branches=branches
            )
        output, missing_attendance = render_completeness(report_date, branches, filed)
    except ReportingError as exc:
        output = (
            f"Attendance completeness — {report_date.isoformat()} (PNG)\n\n"
            f"ERROR: {exc}\n"
        )
        missing_attendance = []
        exit_code = 2
    else:
        exit_code = 1 if missing_attendance else 0

    print(output, end="")
    try:
        write_logs(output, report_date, repo_root=repo_root)
    except OSError as exc:
        print(f"ERROR: Could not write completeness logs: {exc}", file=sys.stderr)
        return 2
    return exit_code


if __name__ == "__main__":
    sys.exit(main())
