"""Phase 1 vital-few CEO dashboard contract tests."""

from __future__ import annotations

from datetime import date, timedelta
import json
from pathlib import Path

import pytest

from analytics.ceo_vital_few import _week_start_and_days_elapsed, build_phase1_dashboard
from analytics.phase4_portal import dispatch_http_request


def test_phase1_contract_has_trends_baselines_thresholds_and_completeness(tmp_path: Path) -> None:
    _seed_history(tmp_path)

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    by_id = {kpi["id"]: kpi for kpi in waigani["kpis"]}

    assert payload["contract_version"] == "ceo-kpi.v1"
    assert payload["presentation_only"] is True
    assert payload["writes_back"] is False
    assert len(by_id) == 6
    assert "staff_productivity" not in by_id
    assert "sales_per_active_staff" not in by_id
    assert by_id["average_basket"]["value"] == 8.75
    assert by_id["average_basket"]["owner"] == "CEO"
    assert by_id["average_basket"]["threshold"]["state"] == "breach"
    assert by_id["sales_per_labor_hour"]["value"] == 70.0
    assert by_id["sales_per_labor_hour"]["target"] == {
        "type": "trailing_8_week_median",
        "value": 100.0,
        "sample_count": 56,
        "expected_sample_count": 56,
    }
    assert by_id["sales_per_labor_hour"]["threshold"]["state"] == "breach"
    assert by_id["conversion_rate"]["threshold"]["state"] == "healthy"
    assert by_id["attendance_rate"]["value"] == 0.8
    assert by_id["attendance_rate"]["threshold"]["boundary"] == 0.9
    assert by_id["stock_release_to_sales"]["cadence"] == "weekly"
    assert by_id["stock_release_to_sales"]["threshold"]["state"] == "breach"
    assert by_id["attendance_rate"]["source"]["records"]
    assert waigani["exception_count"] == 5
    exceptions = {item["kpi_id"]: item for item in waigani["exceptions"]}
    assert exceptions["sales_per_labor_hour"]["owner"] == "Francis Ano"
    assert exceptions["sales_per_labor_hour"]["owner_role"] == "supervisor"
    assert exceptions["stock_release_to_sales"]["owner"] == "Pricing process — clerk not assessable"
    assert exceptions["stock_release_to_sales"]["owner_role"] == "pricing_clerk"
    assert all(f"Waigani — {item['owner']}:" in item["message"] for item in waigani["exceptions"] if item["owner_role"] != "pricing_clerk")
    assert "not assessable" in exceptions["stock_release_to_sales"]["message"]
    assert payload["top_priority"]["advisory_only"] is True
    assert payload["top_priority"]["message"].startswith("Priority: Waigani — ")
    assert payload["top_priority"]["owner"] in payload["top_priority"]["message"]
    assert payload["gated_domains"][0]["status"] == "blocked"
    assert "revenue is not profit" in payload["gated_domains"][0]["reason"].lower()


def test_active_vital_few_routes_are_read_only_and_exception_first(tmp_path: Path) -> None:
    _seed_history(tmp_path)

    api = dispatch_http_request(
        method="GET",
        target="/api/ceo/vital-few?date=2026-03-04&branch=waigani",
        root=tmp_path,
    )
    api_body = json.loads(api.body)
    assert api.status_code == 200
    assert api_body["service"] == "ceo_vital_few_api"
    assert api_body["payload"]["selected_scope"] == "waigani"
    assert "deprecated" not in api_body

    default_page = dispatch_http_request(
        method="GET",
        target="/ceo/vital-few?date=2026-03-04&branch=waigani",
        root=tmp_path,
    )
    default_html = default_page.body.decode("utf-8")
    assert default_page.status_code == 200
    assert default_html.index("Branch Scoreboard") < default_html.index("Today’s single priority")
    assert "Shared team scoreboard" in default_html
    assert "Weekly Sales vs Target" in default_html
    assert "This week (Sat–Fri) · day 5 of 7 · from 2026-02-28" in default_html
    assert "No target set" in default_html
    assert "Today’s single priority" in default_html
    assert default_html.count('class="kpi ') == 5
    assert "Staff productivity" not in default_html
    assert "Sales per active staff" not in default_html
    assert "<h3>Conversion rate</h3>" not in default_html
    assert "Target / baseline" in default_html
    assert "Threshold" in default_html
    assert "Source" in default_html
    assert "Cadence" in default_html
    assert "Revenue is not profit" in default_html
    assert "Owner: Francis Ano" in default_html
    assert "Moviyo Alex" in default_html
    assert "Owner: Pricing process — clerk not assessable" in default_html

    full_page = dispatch_http_request(
        method="GET",
        target="/ceo/vital-few?date=2026-03-04&branch=waigani&show=all",
        root=tmp_path,
    )
    full_html = full_page.body.decode("utf-8")
    assert full_page.status_code == 200
    assert full_html.count('class="kpi ') == 6
    assert "<h3>Conversion rate</h3>" in full_html

    rejected_write = dispatch_http_request(
        method="POST",
        target="/api/ceo/vital-few?date=2026-03-04",
        root=tmp_path,
    )
    assert rejected_write.status_code == 405


def test_pricing_exceptions_come_from_preview_for_selected_date_and_branch(tmp_path: Path) -> None:
    _seed_history(tmp_path)
    preview = tmp_path / "records" / "structured_taop_preview" / "pricing_stock_release" / "waigani"
    preview.mkdir(parents=True)
    (preview / "2026-03-04.json").write_text(json.dumps({"items": [
        {"bale_id": "B1", "item_name": "Shirts", "gp_pct": 12},
        {"bale_id": "B2", "item_name": "Trousers", "gp_pct": 60},
    ]}))
    (preview / "2026-03-03.json").write_text(json.dumps({"items": [
        {"bale_id": "OLD", "item_name": "Old stock", "gp_pct": -10},
    ]}))

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    assert [flag["level"] for flag in waigani["pricing_exceptions"]] == ["FAILURE", "REVIEW"]
    assert all(flag["source_record"].endswith("/2026-03-04.json") for flag in waigani["pricing_exceptions"])
    page = dispatch_http_request(method="GET", target="/ceo/vital-few?date=2026-03-04&branch=waigani", root=tmp_path)
    html = page.body.decode("utf-8")
    assert "Pricing exceptions · 2026-03-04" in html
    assert "Shirts" in html and "Trousers" in html
    assert "Old stock" not in html


@pytest.mark.parametrize("unexcused_status", ["absent_without_notice", "absent"])
def test_unexcused_absence_breaches_and_names_branch_and_count(
    tmp_path: Path,
    unexcused_status: str,
) -> None:
    _seed_attendance_history(tmp_path, branch="waigani", current_statuses=["present"] * 9 + [unexcused_status])

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    absence = next(kpi for kpi in waigani["kpis"] if kpi["id"] == "absence_leave_load")

    assert absence["value"] == 0.1
    assert absence["unexcused_absence"] == {"value": 0.1, "unit": "PERCENT", "count": 1}
    assert absence["threshold"]["state"] == "breach"
    assert absence["threshold"]["boundary"] == 1.0
    assert next(item for item in waigani["exceptions"] if item["kpi_id"] == "absence_leave_load")["message"] == (
        "Waigani — Francis Ano: 1 staff absent without notice."
    )
    assert payload["top_priority"]["message"] == "Priority: Waigani — Francis Ano: 1 staff absent without notice."


def test_missing_staff_performance_inputs_do_not_create_retired_kpi_gap(tmp_path: Path) -> None:
    _seed_history(tmp_path)
    current_path = tmp_path / "analytics" / "branch_daily" / "waigani" / "2026-03-04.json"
    current = json.loads(current_path.read_text(encoding="utf-8"))
    current.update(
        gross_sales=1000.0,
        active_staff_count=None,
        total_items_moved=None,
        total_assisting_count=None,
    )
    _write_json(current_path, current)
    _write_attendance(
        tmp_path,
        branch="waigani",
        report_date="2026-03-04",
        statuses=["present"] * 10,
    )
    _write_json(
        tmp_path / "records" / "structured" / "pricing_stock_release" / "waigani" / "2026-03-04.json",
        {
            "branch_slug": "waigani",
            "report_date": "2026-03-04",
            "status": "accepted",
            "metrics": {"total_amount": 50.0},
            "warnings": [],
        },
    )

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)

    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    ids = {kpi["id"] for kpi in waigani["kpis"]}
    assert "staff_productivity" not in ids
    assert "sales_per_active_staff" not in ids
    assert payload["top_priority"]["kind"] == "no_exception"


def test_unknown_branch_or_role_owner_is_unnamed(tmp_path: Path) -> None:
    _seed_history(tmp_path)
    path = tmp_path / "analytics" / "appointments" / "register.json"
    register = json.loads(path.read_text(encoding="utf-8"))
    register["appointments"] = []
    path.write_text(json.dumps(register), encoding="utf-8")

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    stock_exception = next(
        item for item in waigani["exceptions"] if item["kpi_id"] == "stock_release_to_sales"
    )

    assert stock_exception["owner"] == "Pricing process — clerk not assessable"
    assert "not assessable" in stock_exception["message"]
    assert waigani["appointments"]["supervisor"]["state"] == "unnamed"


def test_editing_appointment_register_changes_displayed_owner(tmp_path: Path) -> None:
    _seed_history(tmp_path)
    path = tmp_path / "analytics" / "appointments" / "register.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    for row in payload["appointments"]:
        if row["branch"] == "waigani":
            row["holder_name"] = "New Supervisor" if row["post"] == "supervisor" else "New Clerk"
    path.write_text(json.dumps(payload), encoding="utf-8")

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    by_id = {item["kpi_id"]: item for item in waigani["exceptions"]}

    assert by_id["sales_per_labor_hour"]["owner"] == "New Supervisor"
    assert by_id["stock_release_to_sales"]["owner"] == "Pricing process — clerk not assessable"
    assert waigani["appointments"]["pricing_clerk"]["label"] == "New Clerk"


def test_excused_only_absence_stays_healthy_above_old_zero_baseline(tmp_path: Path) -> None:
    statuses = ["present"] * 7 + ["sick", "leave", "absent_with_notice"]
    _seed_attendance_history(tmp_path, branch="waigani", current_statuses=statuses)

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    absence = next(kpi for kpi in waigani["kpis"] if kpi["id"] == "absence_leave_load")

    assert absence["value"] == 0.3
    assert absence["target"]["value"] == 0.0
    assert absence["unexcused_absence_count"] == 0
    assert absence["threshold"]["state"] == "healthy"
    assert all(item["kpi_id"] != "absence_leave_load" for item in waigani["exceptions"])
    assert payload["top_priority"]["kpi_id"] != "absence_leave_load"


def test_lae_5th_street_2026_07_26_notified_absence_is_clean(tmp_path: Path) -> None:
    statuses = ["present"] * 14 + ["late"] + ["off"] * 4 + ["absent_with_notice"]
    _write_attendance(tmp_path, branch="lae_5th_street", report_date="2026-07-26", statuses=statuses)

    payload = build_phase1_dashboard("2026-07-26", branch="lae_5th_street", root=tmp_path)
    fifth_street = next(scope for scope in payload["branches"] if scope["scope_id"] == "lae_5th_street")
    by_id = {kpi["id"]: kpi for kpi in fifth_street["kpis"]}
    absence = by_id["absence_leave_load"]

    assert by_id["attendance_rate"]["value"] == 0.9375
    assert absence["value"] == 0.0625
    assert absence["unexcused_absence"] == {"value": 0.0, "unit": "PERCENT", "count": 0}
    assert absence["threshold"]["state"] == "healthy"
    assert all(item["kpi_id"] != "absence_leave_load" for item in fifth_street["exceptions"])
    assert payload["top_priority"]["kpi_id"] != "absence_leave_load"


def test_suspension_is_context_and_does_not_breach(tmp_path: Path) -> None:
    _write_attendance(
        tmp_path,
        branch="waigani",
        report_date="2026-03-04",
        statuses=["present"] * 9 + ["on_suspension"],
    )

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    absence = next(kpi for kpi in waigani["kpis"] if kpi["id"] == "absence_leave_load")

    assert absence["value"] == 0.1
    assert absence["on_suspension_count"] == 1
    assert absence["unexcused_absence_count"] == 0
    assert absence["threshold"]["state"] == "healthy"
    assert all(item["kpi_id"] != "absence_leave_load" for item in waigani["exceptions"])


def test_unexcused_absence_floor_is_config_driven(tmp_path: Path) -> None:
    _seed_attendance_history(
        tmp_path,
        branch="waigani",
        current_statuses=["present"] * 8 + ["absent_without_notice"] * 2,
    )
    config_path = tmp_path / "config" / "thresholds.yaml"
    config_path.parent.mkdir(parents=True, exist_ok=True)
    config_path.write_text("thresholds:\n  hr_attendance:\n    unexcused_absence_floor: 3\n", encoding="utf-8")

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    absence = next(kpi for kpi in waigani["kpis"] if kpi["id"] == "absence_leave_load")

    assert absence["threshold"]["boundary"] == 3.0
    assert absence["threshold"]["trigger_count"] == 2
    assert absence["threshold"]["state"] == "healthy"


@pytest.mark.parametrize(
    ("report_date", "expected_start", "expected_days"),
    [
        (date(2026, 2, 28), date(2026, 2, 28), 1),
        (date(2026, 3, 4), date(2026, 2, 28), 5),
        (date(2026, 3, 6), date(2026, 2, 28), 7),
    ],
    ids=["saturday", "mid_week", "friday"],
)
def test_week_start_and_days_elapsed(
    report_date: date,
    expected_start: date,
    expected_days: int,
) -> None:
    assert _week_start_and_days_elapsed(report_date) == (expected_start, expected_days)


def test_branch_scoreboard_sums_saturday_to_report_date_and_flags_missing_day(tmp_path: Path) -> None:
    _seed_history(tmp_path)
    (tmp_path / "analytics" / "branch_daily" / "waigani" / "2026-03-01.json").unlink()

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    scoreboard = waigani["scoreboard"]
    enterprise_scoreboard = payload["enterprise"]["scoreboard"]

    assert scoreboard["daily"]["foot_traffic"]["value"] == 100.0
    assert scoreboard["daily"]["sales"]["value"] == 700.0
    assert scoreboard["window_start"] == "2026-02-28"
    assert scoreboard["days_elapsed"] == 5
    assert scoreboard["weekly"]["foot_traffic"]["value"] == 400.0
    assert scoreboard["weekly"]["sales"]["value"] == 3700.0
    assert scoreboard["weekly"]["sales"]["observed_days"] == 4
    assert scoreboard["data_completeness"]["status"] == "partial"
    assert scoreboard["triggers_exceptions"] is False
    assert enterprise_scoreboard["weekly"]["foot_traffic"]["value"] == 400.0
    assert enterprise_scoreboard["weekly"]["sales"]["value"] == 3700.0
    assert enterprise_scoreboard["data_completeness"]["expected_units"] == 20
    assert enterprise_scoreboard["data_completeness"]["status"] == "partial"


def test_enterprise_scoreboard_sums_all_branches(tmp_path: Path) -> None:
    _write_owner_config(tmp_path)
    selected = date(2026, 3, 4)
    branch_sales = {
        "waigani": 100.0,
        "bena_road": 200.0,
        "lae_5th_street": 300.0,
        "lae_malaita": 400.0,
    }
    for branch, sales in branch_sales.items():
        for offset in range(7):
            report_date = (selected - timedelta(days=offset)).isoformat()
            _write_json(
                tmp_path / "analytics" / "branch_daily" / branch / f"{report_date}.json",
                {
                    "branch": branch,
                    "report_date": report_date,
                    "gross_sales": sales,
                    "traffic": sales / 10,
                    "served": sales / 20,
                },
            )

    payload = build_phase1_dashboard("2026-03-04", root=tmp_path)
    enterprise = payload["enterprise"]["scoreboard"]

    assert enterprise["daily"]["foot_traffic"]["value"] == 100.0
    assert enterprise["daily"]["sales"]["value"] == 1000.0
    assert enterprise["weekly"]["foot_traffic"]["value"] == 500.0
    assert enterprise["weekly"]["sales"]["value"] == 5000.0
    assert enterprise["data_completeness"]["status"] == "complete"
    assert enterprise["data_completeness"]["expected_units"] == 20
    for branch_scope in payload["branches"]:
        expected_daily_sales = branch_sales[branch_scope["scope_id"]]
        assert branch_scope["scoreboard"]["daily"]["sales"]["value"] == expected_daily_sales
        assert branch_scope["scoreboard"]["weekly"]["sales"]["value"] == expected_daily_sales * 5


def test_scoreboard_resets_on_saturday(tmp_path: Path) -> None:
    _seed_history(tmp_path)

    payload = build_phase1_dashboard("2026-02-28", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    scoreboard = waigani["scoreboard"]

    assert scoreboard["window_start"] == "2026-02-28"
    assert scoreboard["days_elapsed"] == 1
    assert scoreboard["weekly"]["foot_traffic"]["value"] == 100.0
    assert scoreboard["weekly"]["sales"]["value"] == 1000.0


def test_average_basket_is_unavailable_when_customers_served_is_zero(tmp_path: Path) -> None:
    _seed_history(tmp_path)
    current_path = tmp_path / "analytics" / "branch_daily" / "waigani" / "2026-03-04.json"
    current = json.loads(current_path.read_text(encoding="utf-8"))
    current["served"] = 0
    _write_json(current_path, current)

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    basket = next(kpi for kpi in waigani["kpis"] if kpi["id"] == "average_basket")

    assert basket["value"] is None
    assert basket["threshold"]["state"] == "unavailable"
    assert basket["data_completeness"]["status"] == "unavailable"
    assert "customers_served:zero_denominator" in basket["data_completeness"]["issues"]


@pytest.mark.parametrize(
    ("target", "expected_state", "expected_pro_rata", "expected_percentage", "expected_gap"),
    [
        (7000, "breach", 5000.0, 0.94, -300.0),
        (6000, "healthy", 4285.7143, 1.0967, 414.2857),
        (None, "no_target_set", None, None, None),
    ],
    ids=["below_target", "above_target", "no_target"],
)
def test_weekly_sales_vs_target_is_config_driven_and_supervisor_owned(
    tmp_path: Path,
    target: int | None,
    expected_state: str,
    expected_pro_rata: float | None,
    expected_percentage: float | None,
    expected_gap: float | None,
) -> None:
    _seed_history(tmp_path)
    target_value = "null" if target is None else str(target)
    sales_targets = tmp_path / "config" / "sales_targets.yaml"
    sales_targets.write_text(
        "weekly_sales_targets:\n"
        f"  waigani: {target_value}\n"
        "  bena_road: null\n"
        "  lae_5th_street: null\n"
        "  lae_malaita: null\n",
        encoding="utf-8",
    )

    payload = build_phase1_dashboard("2026-03-04", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    signal = waigani["role_signals"][0]

    assert signal["id"] == "weekly_sales_vs_target"
    assert signal["owner"] == "Francis Ano"
    assert signal["weekly_sales"] == 4700.0
    assert signal["days_elapsed"] == 5
    assert signal["pro_rata_target"] == expected_pro_rata
    assert signal["percentage_of_target"] == expected_percentage
    assert signal["gap"] == expected_gap
    assert signal["threshold"]["state"] == expected_state
    assert all(exception["kpi_id"] != signal["id"] for exception in waigani["exceptions"])


def test_weekly_sales_target_card_shows_pro_rata_pace_context(tmp_path: Path) -> None:
    _seed_history(tmp_path)
    (tmp_path / "config" / "sales_targets.yaml").write_text(
        "weekly_sales_targets:\n"
        "  waigani: 7000\n",
        encoding="utf-8",
    )

    page = dispatch_http_request(
        method="GET",
        target="/ceo/vital-few?date=2026-03-04&branch=waigani",
        root=tmp_path,
    )
    html = page.body.decode("utf-8")

    assert '<article class="panel signal breach">' in html
    assert '<div class="value">94.0%</div>' in html
    assert "K300.00 below pro-rata target" in html
    assert (
        "Week-to-date sales K4,700.00 · day 5 of 7 · pro-rata target K5,000.00 "
        "· full weekly target K7,000.00"
    ) in html


def test_friday_sales_pace_uses_full_weekly_target(tmp_path: Path) -> None:
    _seed_history(tmp_path)
    sales_targets = tmp_path / "config" / "sales_targets.yaml"
    sales_targets.write_text(
        "weekly_sales_targets:\n"
        "  waigani: 7000\n",
        encoding="utf-8",
    )

    payload = build_phase1_dashboard("2026-02-27", branch="waigani", root=tmp_path)
    waigani = next(scope for scope in payload["branches"] if scope["scope_id"] == "waigani")
    signal = waigani["role_signals"][0]

    assert signal["days_elapsed"] == 7
    assert signal["weekly_sales"] == 7000.0
    assert signal["pro_rata_target"] == signal["target"] == 7000.0
    assert signal["percentage_of_target"] == 1.0
    assert signal["gap"] == 0.0
    assert signal["threshold"]["state"] == "healthy"


def test_existing_deprecated_ceo_routes_remain_hidden(tmp_path: Path) -> None:
    _seed_history(tmp_path)

    response = dispatch_http_request(
        method="GET",
        target="/api/ceo/overview?date=2026-03-04",
        root=tmp_path,
    )
    assert response.status_code == 404
    assert json.loads(response.body)["error"] == "deprecated_surface_hidden"


def _seed_history(root: Path) -> None:
    _write_owner_config(root)
    selected = date(2026, 3, 4)
    for offset in range(62, -1, -1):
        report_date = selected - timedelta(days=offset)
        is_current = report_date == selected
        sales = 700.0 if is_current else 1000.0
        labor_hours = 10.0
        traffic = 100
        served = 80
        active_staff = 10
        moved = 40 if is_current else 80
        assists = 10 if is_current else 20
        released = 7000.0 if is_current else 50.0
        attendance = (["present"] * 8 + ["absent"] * 2) if is_current else (["present"] * 19 + ["leave"])
        iso_date = report_date.isoformat()

        _write_json(
            root / "analytics" / "branch_daily" / "waigani" / f"{iso_date}.json",
            {
                "branch": "waigani",
                "report_date": iso_date,
                "gross_sales": sales,
                "labor_hours": labor_hours,
                "traffic": traffic,
                "served": served,
                "active_staff_count": active_staff,
                "total_items_moved": moved,
                "total_assisting_count": assists,
                "warnings": [],
                "source_records": {
                    "sales_income": f"records/structured/sales_income/waigani/{iso_date}.json",
                    "hr_performance": f"records/structured/hr_performance/waigani/{iso_date}.json",
                },
            },
        )
        _write_json(
            root / "records" / "structured" / "hr_attendance" / "waigani" / f"{iso_date}.json",
            {
                "branch": "waigani",
                "report_date": iso_date,
                "status": "accepted",
                "items": [
                    {"staff_name": f"Staff {index}", "status": status}
                    for index, status in enumerate(attendance, start=1)
                ],
                "warnings": [],
            },
        )
        _write_json(
            root / "records" / "structured" / "pricing_stock_release" / "waigani" / f"{iso_date}.json",
            {
                "branch_slug": "waigani",
                "report_date": iso_date,
                "status": "accepted",
                "metrics": {"total_amount": released},
                "warnings": [],
            },
        )


def _seed_attendance_history(root: Path, *, branch: str, current_statuses: list[str]) -> None:
    _write_owner_config(root)
    selected = date(2026, 3, 4)
    for offset in range(56, -1, -1):
        report_date = selected - timedelta(days=offset)
        statuses = current_statuses if report_date == selected else ["present"] * 10
        _write_attendance(root, branch=branch, report_date=report_date.isoformat(), statuses=statuses)


def _write_attendance(root: Path, *, branch: str, report_date: str, statuses: list[str]) -> None:
    counts = {status: statuses.count(status) for status in set(statuses)}
    _write_json(
        root / "records" / "structured" / "hr_attendance" / branch / f"{report_date}.json",
        {
            "branch": branch,
            "report_date": report_date,
            "status": "accepted",
            "items": [
                {"staff_name": f"Staff {index}", "status": status}
                for index, status in enumerate(statuses, start=1)
            ],
            "metrics": {
                "present_count": counts.get("present", 0) + counts.get("late", 0),
                "on_time_present_count": counts.get("present", 0),
                "late_count": counts.get("late", 0),
                "absent_with_notice_count": counts.get("absent_with_notice", 0),
                "absent_without_notice_count": counts.get("absent_without_notice", 0),
                "on_suspension_count": counts.get("on_suspension", 0),
                "off_count": counts.get("off", 0),
                "annual_leave_count": counts.get("leave", 0),
                "sick_count": counts.get("sick", 0),
                "absent_count": (
                    counts.get("absent", 0)
                    + counts.get("absent_with_notice", 0)
                    + counts.get("absent_without_notice", 0)
                ),
                "legacy_absent_count": counts.get("absent", 0),
                "total_staff_records": len(statuses),
            },
            "warnings": [],
        },
    )


def _write_owner_config(root: Path) -> None:
    path = root / "config" / "branches.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    (path.parent / "branches.yaml").write_text(
        "branches:\n"
        "  - slug: waigani\n"
        "  - slug: bena_road\n"
        "  - slug: lae_malaita\n"
        "  - slug: lae_5th_street\n",
        encoding="utf-8",
    )
    _write_json(root / "analytics" / "appointments" / "register.json", {
        "posts": [{"post": "supervisor", "label": "Supervisor", "prints_on_board": 1},
                  {"post": "pricing_clerk", "label": "Pricing Clerk", "prints_on_board": 1}],
        "appointments": [
        {"branch": branch, "post": post, "holder_name": name, "basis": "substantive",
         "start_date": "2026-01-01", "end_date": "2026-12-31"}
        for branch, roles in {
            "waigani": {"supervisor": "Francis Ano", "pricing_clerk": "Moviyo Alex"},
            "bena_road": {"supervisor": "Lisah Gane", "pricing_clerk": "Erick Tobby"},
            "lae_5th_street": {"supervisor": "Joycelyn Alu", "pricing_clerk": "Goinake Ihene"},
            "lae_malaita": {"supervisor": "Renate Norman", "pricing_clerk": "Kerry Iki"},
        }.items() for post, name in roles.items()]})


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
