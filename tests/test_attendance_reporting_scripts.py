from __future__ import annotations

import csv
from datetime import datetime, timezone
from pathlib import Path
import sqlite3

from apps.data_capture.db import CaptureStore
from apps.data_capture.domain import ValidatedReport
from scripts.attendance_completeness import main as completeness_main
from scripts.attendance_completeness import yesterday_in_png
from scripts.pay_period_summary import main as pay_period_main


def _capture_fixture(
    tmp_path: Path,
    monkeypatch,
    *,
    branches: tuple[str, ...] = ("waigani", "bena_road"),
) -> tuple[CaptureStore, dict[str, str]]:
    (tmp_path / "config").mkdir()
    branch_config = "branches:\n" + "".join(
        f"  - slug: {branch}\n    name: {branch}\n" for branch in branches
    )
    (tmp_path / "config" / "branches.yaml").write_text(branch_config, encoding="utf-8")
    database = tmp_path / "capture.sqlite3"
    monkeypatch.setenv("TOPTOWN_CAPTURE_DB", str(database))
    store = CaptureStore(database)
    store.initialize()
    users = {
        branch: store.create_user(
            full_name=f"{branch} Supervisor",
            username=f"supervisor-{branch}",
            password="safe-password-123",
            role="supervisor",
            branch=branch,
            actor_user_id=None,
        )
        for branch in branches
    }
    return store, users


def _report(
    report_type: str,
    report_date: str,
    *,
    lines: tuple[dict[str, object], ...] = (),
    metrics: dict[str, object] | None = None,
) -> ValidatedReport:
    return ValidatedReport(
        report_type=report_type,
        report_date=report_date,
        lines=lines,
        metrics=metrics or {},
        details={},
    )


def _database_rows(database: Path) -> dict[str, list[tuple[object, ...]]]:
    with sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True) as connection:
        tables = (
            "reports",
            "report_lines",
            "report_status_events",
            "audit_log",
            "staff",
            "signal_outbox",
        )
        return {
            table: [tuple(row) for row in connection.execute(f"SELECT * FROM {table} ORDER BY 1")]
            for table in tables
        }


def test_png_yesterday_uses_png_calendar_day() -> None:
    assert yesterday_in_png(datetime(2026, 7, 25, 13, 30, tzinfo=timezone.utc)).isoformat() == "2026-07-24"
    assert yesterday_in_png(datetime(2026, 7, 25, 15, 30, tzinfo=timezone.utc)).isoformat() == "2026-07-25"


def test_completeness_counts_current_attendance_and_writes_matching_logs(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    store, users = _capture_fixture(tmp_path, monkeypatch)
    store.submit(
        [_report("hr_attendance", "2026-07-24")],
        branch="waigani",
        submitted_by=users["waigani"],
    )

    exit_code = completeness_main(["--date", "2026-07-24"], repo_root=tmp_path)
    output = capsys.readouterr().out

    assert exit_code == 1
    assert "waigani: hr_attendance [PAYROLL-CRITICAL]: ✅ filed" in output
    assert "bena_road: hr_attendance [PAYROLL-CRITICAL]: ❌ MISSING" in output
    assert "Attendance complete: 1/2 branches — MISSING: bena_road" in output
    assert (tmp_path / "reports" / "completeness" / "2026-07-24.log").read_text() == output
    assert (tmp_path / "reports" / "completeness" / "latest.log").read_text() == output

    store.submit(
        [_report("hr_attendance", "2026-07-24")],
        branch="bena_road",
        submitted_by=users["bena_road"],
    )
    assert completeness_main(["--date", "2026-07-24"], repo_root=tmp_path) == 0
    assert "Attendance complete: 2/2 branches — all branches filed" in capsys.readouterr().out


def test_completeness_handles_missing_database_without_creating_it(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "branches.yaml").write_text(
        "branches:\n  - slug: waigani\n", encoding="utf-8"
    )
    missing = tmp_path / "missing" / "capture.sqlite3"
    monkeypatch.setenv("TOPTOWN_CAPTURE_DB", str(missing))

    assert completeness_main(["--date", "2026-07-24"], repo_root=tmp_path) == 2
    assert "ERROR: Capture database not found" in capsys.readouterr().out
    assert not missing.exists()


def test_completeness_only_expects_new_branch_from_active_from(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    _capture_fixture(tmp_path, monkeypatch)
    (tmp_path / "config" / "branches.yaml").write_text(
        "branches:\n"
        "  - slug: waigani\n"
        "  - slug: bena_road\n"
        "  - slug: luvalave\n"
        "    active_from: 2026-08-10\n",
        encoding="utf-8",
    )

    assert completeness_main(["--date", "2026-08-09"], repo_root=tmp_path) == 1
    before = capsys.readouterr().out
    assert "luvalave" not in before
    assert "Attendance complete: 0/2 branches" in before

    assert completeness_main(["--date", "2026-08-10"], repo_root=tmp_path) == 1
    on_date = capsys.readouterr().out
    assert "luvalave: hr_attendance [PAYROLL-CRITICAL]: ❌ MISSING" in on_date
    assert "Attendance complete: 0/3 branches" in on_date


def test_pay_period_summary_counts_statuses_gaps_and_current_labour_hours(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    store, users = _capture_fixture(tmp_path, monkeypatch)
    store.import_staff(
        [
            ("waigani", "Alice Example"),
            ("waigani", "Bob Example"),
            ("waigani", "Former Example"),
            ("bena_road", "Cara Example"),
        ],
        valid_branches=("waigani", "bena_road"),
    )
    former = next(row for row in store.list_staff() if row["full_name"] == "Former Example")
    store.set_staff_active(
        former["staff_id"], is_active=False, actor_user_id=users["waigani"]
    )

    first = store.submit(
        [
            _report(
                "hr_attendance",
                "2026-07-25",
                lines=(
                    {"staff_name": "Alice Example", "status": "present"},
                    {"staff_name": "Bob Example", "status": "off"},
                ),
            )
        ],
        branch="waigani",
        submitted_by=users["waigani"],
    )[0]
    store.submit(
        [
            _report(
                "hr_attendance",
                "2026-07-25",
                lines=(
                    {"staff_name": "Alice Example", "status": "late"},
                    {
                        "staff_name": "Bob Example",
                        "status": "sick",
                        "certificate_sighted": False,
                    },
                ),
            )
        ],
        branch="waigani",
        submitted_by=users["waigani"],
        supersedes={"hr_attendance": first},
        change_reason="Correct attendance statuses.",
    )
    store.submit(
        [
            _report(
                "hr_attendance",
                "2026-07-26",
                lines=(
                    {
                        "staff_name": "Alice Example",
                        "status": "sick",
                        "certificate_sighted": True,
                    },
                    {"staff_name": "Bob Example", "status": "absent"},
                ),
            )
        ],
        branch="waigani",
        submitted_by=users["waigani"],
    )
    store.submit(
        [
            _report(
                "hr_attendance",
                "2026-07-25",
                lines=({"staff_name": "Cara Example", "status": "present"},),
            )
        ],
        branch="bena_road",
        submitted_by=users["bena_road"],
    )
    for report_date, hours in (("2026-07-25", "10"), ("2026-07-26", "2.5")):
        store.submit(
            [_report("sales_income", report_date, metrics={"labour_hours": hours})],
            branch="waigani",
            submitted_by=users["waigani"],
        )

    database = Path(store.path)
    before = _database_rows(database)
    output = tmp_path / "able.csv"
    exit_code = pay_period_main(
        [
            "--start",
            "2026-07-25",
            "--end",
            "2026-07-27",
            "--out",
            str(output),
        ],
        repo_root=tmp_path,
    )
    after = _database_rows(database)

    assert exit_code == 0
    assert before == after
    assert "Staff rows: 3; branch summaries: 2." in capsys.readouterr().out
    with output.open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    staff = {row["staff_name"]: row for row in rows if row["row_type"] == "staff"}
    branches = {row["branch"]: row for row in rows if row["row_type"] == "branch_summary"}

    assert set(staff) == {"Alice Example", "Bob Example", "Cara Example"}
    assert (staff["Alice Example"]["present_days"], staff["Alice Example"]["late_days"]) == ("0", "1")
    assert (staff["Alice Example"]["sick_days"], staff["Alice Example"]["sick_certified_days"]) == ("1", "1")
    assert (staff["Bob Example"]["sick_days"], staff["Bob Example"]["sick_uncertified_days"]) == ("1", "1")
    assert staff["Bob Example"]["absent_days"] == "1"
    assert branches["waigani"]["branch_labour_hours"] == "12.5"
    assert branches["waigani"]["sales_reports_filed"] == "2"
    assert branches["waigani"]["missing_attendance_dates"] == "2026-07-27"
    assert branches["bena_road"]["missing_attendance_dates"] == "2026-07-26;2026-07-27"
