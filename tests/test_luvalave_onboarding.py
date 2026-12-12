"""LuvaLave registry, configuration, and empty-history behavior."""

from __future__ import annotations

from datetime import date
import json
from pathlib import Path

import yaml
from packages.appointments import load_register, resolve

from analytics.ceo_vital_few import build_phase1_dashboard
from analytics.phase3 import build_branch_comparison
from analytics.phase4_portal import dispatch_http_request
from apps.data_capture.master_data import MasterData, STAFF_PERFORMANCE_SECTIONS
from packages.branch_registry import (
    active_branch_slugs,
    configured_branch_records,
)
from scripts.make_notice import BRANCHES as FRESH_DROP_BRANCHES


REPO_ROOT = Path(__file__).resolve().parents[1]


def test_luvalave_registry_sections_owners_target_and_fresh_drop_label() -> None:
    records = {record.slug: record for record in configured_branch_records(REPO_ROOT)}
    luvalave = records["luvalave"]
    register = load_register(REPO_ROOT)
    targets = yaml.safe_load((REPO_ROOT / "config" / "sales_targets.yaml").read_text())

    assert luvalave.display_name == "LuvaLave"
    assert luvalave.town == "Goroka"
    assert luvalave.channel_label == "[GOROKA – LUVALAVE]"
    assert luvalave.active_from == date(2026, 8, 12)
    assert "luvalave" in MasterData(REPO_ROOT).branches()
    assert MasterData(REPO_ROOT).section_choices("luvalave") == list(STAFF_PERFORMANCE_SECTIONS)
    assert resolve(register, "luvalave", "supervisor", "2026-11-24")["label"] == "Erick Tobby (Acting)"
    assert resolve(register, "luvalave", "pricing_clerk", "2026-11-24")["state"] == "unnamed"
    assert targets["weekly_sales_targets"]["luvalave"] == 13000.85
    assert ("luvalave", "[GOROKA – LUVALAVE]") in FRESH_DROP_BRANCHES


def test_registry_active_from_is_inclusive(tmp_path: Path) -> None:
    _write_registry(tmp_path, active_from="2026-08-10")

    assert active_branch_slugs(date(2026, 8, 9), root=tmp_path) == ("waigani",)
    assert active_branch_slugs(date(2026, 8, 10), root=tmp_path) == (
        "waigani",
        "luvalave",
    )
    assert active_branch_slugs(date(2026, 8, 11), root=tmp_path) == (
        "waigani",
        "luvalave",
    )
    assert {
        row["branch"] for row in build_branch_comparison("2026-08-09", root=tmp_path)["branch_scorecards"]
    } == {"waigani"}
    assert {
        row["branch"] for row in build_branch_comparison("2026-08-10", root=tmp_path)["branch_scorecards"]
    } == {"waigani", "luvalave"}


def test_luvalave_day_one_scoreboard_and_empty_baselines_degrade_gracefully(
    tmp_path: Path,
) -> None:
    active_from = "2026-08-10"
    _write_registry(tmp_path, active_from=active_from)
    (tmp_path / "config" / "sales_targets.yaml").write_text(
        "weekly_sales_targets:\n  luvalave: 23833\n",
        encoding="utf-8",
    )
    _write_json(
        tmp_path / "analytics" / "branch_daily" / "luvalave" / f"{active_from}.json",
        {
            "branch": "luvalave",
            "report_date": active_from,
            "gross_sales": 1000,
            "labor_hours": 10,
            "traffic": 100,
            "served": 50,
            "warnings": [],
        },
    )
    _write_json(
        tmp_path
        / "records"
        / "structured"
        / "hr_attendance"
        / "luvalave"
        / f"{active_from}.json",
        {
            "branch": "luvalave",
            "report_date": active_from,
            "status": "accepted",
            "items": [
                {"staff_name": f"Staff {index}", "status": "present"}
                for index in range(1, 11)
            ],
            "warnings": [],
        },
    )

    before = build_phase1_dashboard("2026-08-09", root=tmp_path)
    payload = build_phase1_dashboard(active_from, branch="luvalave", root=tmp_path)
    luvalave = next(scope for scope in payload["branches"] if scope["scope_id"] == "luvalave")
    by_id = {kpi["id"]: kpi for kpi in luvalave["kpis"]}

    assert {scope["scope_id"] for scope in before["branches"]} == {"waigani"}
    assert luvalave["scoreboard"]["daily"]["foot_traffic"]["value"] == 100.0
    assert luvalave["scoreboard"]["daily"]["sales"]["value"] == 1000.0
    assert luvalave["scoreboard"]["weekly"]["sales"]["value"] == 1000.0
    assert luvalave["scoreboard"]["days_elapsed"] == 1
    assert luvalave["role_signals"][0]["target"] == 23833.0
    for kpi_id in ("average_basket", "sales_per_labor_hour", "conversion_rate"):
        assert by_id[kpi_id]["value"] is not None
        assert by_id[kpi_id]["target"]["value"] is None
        assert by_id[kpi_id]["threshold"]["state"] == "unavailable"
        assert by_id[kpi_id]["data_completeness"]["status"] == "partial"
    assert not {
        "average_basket",
        "sales_per_labor_hour",
        "conversion_rate",
        "stock_release_to_sales",
    } & {exception["kpi_id"] for exception in luvalave["exceptions"]}
    page = dispatch_http_request(
        method="GET",
        target=f"/ceo/vital-few?date={active_from}",
        root=tmp_path,
    )
    assert page.status_code == 200
    assert '<option value="luvalave">LuvaLave</option>' in page.body.decode("utf-8")


def _write_registry(root: Path, *, active_from: str) -> None:
    config = root / "config"
    config.mkdir(parents=True, exist_ok=True)
    (config / "branches.yaml").write_text(
        "branches:\n"
        "  - slug: waigani\n"
        "  - slug: luvalave\n"
        "    name: LuvaLave\n"
        "    town: Goroka\n"
        "    channel_label: '[GOROKA – LUVALAVE]'\n"
        f"    active_from: {active_from}\n",
        encoding="utf-8",
    )


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
