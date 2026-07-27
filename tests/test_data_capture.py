from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
import json
from pathlib import Path
import re
import sqlite3
from zipfile import ZipFile
from io import BytesIO

import pytest
import yaml

from apps.data_capture.app import create_app
from apps.data_capture.db import CaptureStore
from apps.data_capture.domain import (
    STAFF_PERFORMANCE_ROLE_SECTIONS,
    STAFF_ROLES,
    SubmissionError,
    ValidatedReport,
    validate_attendance,
    validate_bales,
    validate_sales,
    validate_staff_performance,
)
from apps.data_capture.exporter import tabular_reports, xlsx_workbook
from apps.data_capture.master_data import (
    MasterData,
    SERVICE_SECTION_BRANCHES,
    add_staff_performance_service_sections,
)
from apps.data_capture.pipeline import build_structured_record
from apps.data_capture.sick_leave import (
    SickLeavePolicy,
    load_sick_leave_policy,
    sick_leave_summary,
)


@pytest.fixture()
def capture_app(tmp_path):
    (tmp_path / "config" / "sections").mkdir(parents=True)
    (tmp_path / "STAFF").mkdir()
    (tmp_path / "config" / "branches.yaml").write_text(
        "branches:\n  - slug: waigani\n    name: Waigani\n"
        "  - slug: bena_road\n    name: Bena Road\n",
        encoding="utf-8",
    )
    (tmp_path / "config" / "products.yaml").write_text(
        "products:\n  - name: Premium Bale\n", encoding="utf-8"
    )
    (tmp_path / "config" / "leave.yaml").write_text(
        "annual_sick_allowance: 6\nleave_year: calendar\napproaching_threshold: 5\n",
        encoding="utf-8",
    )
    (tmp_path / "config" / "sections" / "waigani.yaml").write_text(
        "sections:\n  hr_performance:\n    - Ladies\n    - Mens\n"
        "    - canonical: door\n      label: Doorman / Door Woman\n"
        "      section_type: service\n"
        "      description: Watches over the entrance. Covers both Main Door and Small Door posts.\n"
        "    - canonical: pricing_room\n      label: Pricing Room\n"
        "      section_type: service\n"
        '      description: "Assists the pricing clerk: breaking open bales, sorting, grading, hanging and clipping clothes."\n'
        "    - canonical: till\n      label: Till / Cashier\n"
        "      section_type: service\n"
        '      description: "Cash points for cashiers and till monitors."\n'
        "    - canonical: supervision\n      label: Supervision / Floor\n"
        "      section_type: service\n"
        '      description: "Whole-shop oversight and floor supervision."\n',
        encoding="utf-8",
    )
    (tmp_path / "STAFF" / "master_staff_list.md").write_text(
        "# Staff\n\n## waigani\n\n| Staff Name | Active |\n| --- | --- |\n"
        "| Alice Supervisor | yes |\n| Bob Cashier | yes |\n| Former Worker | no |\n",
        encoding="utf-8",
    )
    app = create_app(
        {
            "TESTING": True,
            "SECRET_KEY": "capture-test-secret",
            "DATABASE": str(tmp_path / "capture.sqlite3"),
            "REPO_ROOT": str(tmp_path),
            "SESSION_COOKIE_SECURE": False,
        }
    )
    store: CaptureStore = app.extensions["capture_store"]
    store.create_user(
        full_name="Alice Supervisor",
        username="alice",
        password="safe-password-123",
        role="supervisor",
        branch="waigani",
        actor_user_id=None,
    )
    store.create_user(
        full_name="Peter Pricing",
        username="peter",
        password="safe-password-456",
        role="pricing_clerk",
        branch="waigani",
        actor_user_id=None,
    )
    # These fixture accounts represent users that predate the additive migration.
    with store.connect() as connection:
        connection.execute("UPDATE users SET must_change_password=0")
    return app


def _login(client, username="alice", password="safe-password-123"):
    page = client.get("/login")
    token = re.search(rb'name="_csrf" value="([^"]+)"', page.data).group(1).decode()
    return client.post(
        "/login",
        data={"_csrf": token, "username": username, "password": password},
        follow_redirects=False,
    )


def _csrf(client, path="/"):
    page = client.get(path)
    return re.search(rb'name="_csrf" value="([^"]+)"', page.data).group(1).decode()


def _create_admin(app, *, username="ops-admin"):
    store: CaptureStore = app.extensions["capture_store"]
    admin_id = store.create_user(
        full_name="Ops Admin",
        username=username,
        password="admin-initial-pass",
        role="admin",
        branch=None,
        actor_user_id=None,
    )
    with store.connect() as connection:
        connection.execute("UPDATE users SET must_change_password=0 WHERE user_id=?", (admin_id,))
    return admin_id


def _seed_sick_leave_reports(app):
    store: CaptureStore = app.extensions["capture_store"]
    masters: MasterData = app.extensions["capture_masters"]
    assert app.test_cli_runner().invoke(args=["import-staff"]).exit_code == 0
    admin_id = _create_admin(app)
    for name in ("Carol Probation", "Dana Probation"):
        store.create_staff(
            full_name=name,
            branch="waigani",
            role=None,
            valid_branches=masters.branches(),
            actor_user_id=admin_id,
        )
    roster = masters.staff("waigani")
    submitter = store.authenticate("alice", "safe-password-123")
    report_dates = [date(2026, 6, 30), *(date(2026, 7, day) for day in range(1, 6))]
    for index, report_date in enumerate(report_dates):
        statuses = {
            "Alice Supervisor": "sick",
            "Bob Cashier": "sick" if index < 5 else "present",
            "Carol Probation": "sick",
            "Dana Probation": "sick" if index < 2 else ("absent" if index == 2 else "off"),
        }
        if index == 0:
            # This represents a sick report from before certificate attestation
            # was added. Missing attestation is intentionally treated as unknown.
            report = ValidatedReport(
                report_type="hr_attendance",
                report_date=report_date.isoformat(),
                lines=tuple(
                    {
                        "record_number": line_number,
                        "staff_name": staff_name,
                        "status": statuses[staff_name],
                    }
                    for line_number, staff_name in enumerate(roster, 1)
                ),
                metrics={},
                details={},
            )
        else:
            certificates = {}
            for staff_name, status in statuses.items():
                if status == "sick":
                    certificates[staff_name] = {
                        "certificate_sighted": "yes" if staff_name == "Alice Supervisor" else "no",
                        "certificate_note": "Reference only" if staff_name == "Alice Supervisor" else "",
                    }
            report = validate_attendance(
                {
                    "report_date": report_date.isoformat(),
                    "statuses": statuses,
                    "certificates": certificates,
                },
                roster=roster,
                today=date(2026, 7, 22),
            )
        store.submit([report], branch="waigani", submitted_by=submitter["user_id"])
    return store, admin_id


def test_sales_validation_reconciles_totals_and_control_record():
    sales, control = validate_sales(
        {
            "report_date": date.today().isoformat(),
            "tills": [
                {
                    "label": "Till 1",
                    "cashier": "Bob Cashier",
                    "assistant": "",
                    "cash": "100.00",
                    "card": "25.25",
                    "z_reading": "125.25",
                    "reason": "",
                }
            ],
            "main_door": "20",
            "served": "10",
            "staff_on_duty": "2",
            "labour_hours": "16",
            "balanced_by": "Alice Supervisor",
            "staffing_issue": "none",
            "stock_issue": "no",
            "pricing_issue": "no",
            "exceptions_escalated": "None",
            "supervisor_confirmation": "yes",
        },
        roster=["Alice Supervisor", "Bob Cashier"],
        supervisors=["Alice Supervisor"],
        variance_threshold=Decimal("5.00"),
    )

    assert sales.metrics["total_sales"] == "125.25"
    assert sales.metrics["conversion_rate"] == "0.5000"
    assert sales.lines[0]["balanced"] is True
    assert control.report_type == "supervisor_control"
    assert control.metrics["cash_variance"] == "0.00"


def test_sales_validation_rejects_unexplained_variance():
    with pytest.raises(SubmissionError) as raised:
        validate_sales(
            {
                "report_date": date.today().isoformat(),
                "tills": [{"label": "T1", "cashier": "Bob", "cash": "10", "card": "0", "z_reading": "0"}],
                "main_door": "1",
                "served": "1",
                "staff_on_duty": "1",
                "labour_hours": "1",
                "balanced_by": "Alice",
                "staffing_issue": "none",
                "stock_issue": "no",
                "pricing_issue": "no",
                "exceptions_escalated": "None",
                "supervisor_confirmation": "yes",
            },
            roster=["Bob"],
            supervisors=["Alice"],
        )

    assert any("Over/Short Reason" in error for error in raised.value.errors)
    assert any("Cash Variance explanation" in error for error in raised.value.errors)


def test_attendance_is_roster_complete_and_bales_flag_unknown_products():
    attendance = validate_attendance(
        {"report_date": date.today().isoformat(), "statuses": {"Alice": "present", "Bob": "off"}},
        roster=["Alice", "Bob"],
    )
    assert attendance.metrics["total_staff_records"] == 2
    with pytest.raises(SubmissionError):
        validate_attendance(
            {"report_date": date.today().isoformat(), "statuses": {"Alice": "present"}},
            roster=["Alice", "Bob"],
        )

    bales = validate_bales(
        {
            "report_date": date.today().isoformat(),
            "bales": [{"item": "Unlisted Bale", "weight": "10.500", "qty": "5", "amount": "50.00"}],
        },
        product_master=["Premium Bale"],
    )
    assert bales.lines[0]["item_resolved"] is False
    assert "not resolved" in bales.warnings[0]


@pytest.mark.parametrize("status", ["late", "absent_with_notice", "absent_without_notice", "on_suspension"])
def test_attendance_accepts_each_new_status_and_rejects_unknown(status):
    report = validate_attendance(
        {"report_date": date.today().isoformat(), "statuses": {"Alice": status}},
        roster=["Alice"],
    )
    assert report.lines[0]["status"] == status

    with pytest.raises(SubmissionError):
        validate_attendance(
            {"report_date": date.today().isoformat(), "statuses": {"Alice": "not_a_status"}},
            roster=["Alice"],
        )


def test_attendance_counts_new_and_legacy_statuses_without_losing_presence_semantics():
    statuses = {
        "Present": "present",
        "Late": "late",
        "Notice": "absent_with_notice",
        "No notice": "absent_without_notice",
        "Suspended": "on_suspension",
        "Sick": "sick",
        "Leave": "leave",
        "Off": "off",
        "Legacy": "absent",
    }
    report = validate_attendance(
        {
            "report_date": date.today().isoformat(),
            "statuses": statuses,
            "certificates": {"Sick": {"certificate_sighted": "no", "certificate_note": ""}},
        },
        roster=statuses,
    )

    assert report.metrics == {
        "present_count": 2,
        "on_time_present_count": 1,
        "late_count": 1,
        "absent_with_notice_count": 1,
        "absent_without_notice_count": 1,
        "on_suspension_count": 1,
        "off_count": 1,
        "annual_leave_count": 1,
        "sick_count": 1,
        "absent_count": 3,
        "legacy_absent_count": 1,
        "total_staff_records": 9,
    }


def test_sick_attestation_is_required_and_only_sick_lines_store_certificate_fields():
    report = validate_attendance(
        {
            "report_date": date.today().isoformat(),
            "statuses": {"Alice": "sick", "Bob": "late"},
            "certificates": {
                "Alice": {
                    "certificate_sighted": "yes",
                    "certificate_note": "Dr Example, 22 July",
                    "diagnosis": "must not be retained",
                },
                "Bob": {"certificate_sighted": "yes", "certificate_note": "must be discarded"},
            },
            "diagnosis": "must not be retained",
        },
        roster=["Alice", "Bob"],
    )

    assert report.lines[0] == {
        "record_number": 1,
        "staff_name": "Alice",
        "status": "sick",
        "certificate_sighted": True,
        "certificate_note": "Dr Example, 22 July",
    }
    assert report.lines[1] == {"record_number": 2, "staff_name": "Bob", "status": "late"}

    no_certificate = validate_attendance(
        {
            "report_date": date.today().isoformat(),
            "statuses": {"Alice": "sick"},
            "certificates": {"Alice": {"certificate_sighted": "no", "certificate_note": ""}},
        },
        roster=["Alice"],
    )
    assert no_certificate.lines[0]["certificate_sighted"] is False

    with pytest.raises(SubmissionError, match="Medical certificate sighting"):
        validate_attendance(
            {"report_date": date.today().isoformat(), "statuses": {"Alice": "sick"}},
            roster=["Alice"],
        )


@pytest.mark.parametrize(
    ("status", "accepted"),
    [
        ("late", True),
        ("absent_with_notice", False),
        ("absent_without_notice", False),
        ("on_suspension", False),
    ],
)
def test_staff_performance_activity_gating_for_new_attendance_statuses(status, accepted):
    data = {
        "report_date": date.today().isoformat(),
        "staff": [
            {
                "staff_name": "Alice",
                "section": "Ladies",
                "role": "sales person",
                "items_moved": "1",
                "assisting": "0",
            }
        ],
    }
    if accepted:
        report = validate_staff_performance(
            data,
            roster=["Alice"],
            sections=["Ladies"],
            attendance={"Alice": status},
        )
        assert report.lines[0]["items_moved"] == 1
    else:
        with pytest.raises(SubmissionError, match="cannot have non-zero activity"):
            validate_staff_performance(
                data,
                roster=["Alice"],
                sections=["Ladies"],
                attendance={"Alice": status},
            )


@pytest.mark.parametrize("score", ["-1", "6", "1.5"])
def test_staff_performance_rejects_scores_outside_integer_zero_to_five(score):
    with pytest.raises(SubmissionError, match="Arrangement score must be a whole number from 0 to 5"):
        validate_staff_performance(
            {
                "report_date": date.today().isoformat(),
                "staff": [{
                    "staff_name": "Alice",
                    "section": "Ladies",
                    "role": "sales person",
                    "items_moved": "1",
                    "assisting": "0",
                    "arrangement_score": score,
                }],
            },
            roster=["Alice"],
            sections=["Ladies"],
            attendance={"Alice": "present"},
        )


def test_staff_performance_accepts_blank_scores_and_preserves_existing_metrics():
    report = validate_staff_performance(
        {
            "report_date": date.today().isoformat(),
            "staff": [{
                "staff_name": "Alice",
                "section": "Ladies",
                "role": "sales person",
                "items_moved": "2",
                "assisting": "1",
                "arrangement_score": "",
                "display_score": "",
                "performance_score": "",
            }],
        },
        roster=["Alice"],
        sections=["Ladies"],
        attendance={"Alice": "present"},
    )

    assert report.lines[0]["arrangement_score"] is None
    assert report.lines[0]["display_score"] is None
    assert report.lines[0]["performance_score"] is None
    assert report.metrics == {
        "total_items_moved": 2,
        "total_assisting": 1,
        "staff_count": 1,
        "avg_arrangement": None,
        "avg_display": None,
        "avg_performance": None,
        "scored_staff_count": 0,
    }


def test_staff_performance_rejects_non_zero_score_for_not_at_work_staff():
    with pytest.raises(SubmissionError, match="cannot have non-zero appraisal scores"):
        validate_staff_performance(
            {
                "report_date": date.today().isoformat(),
                "staff": [{
                    "staff_name": "Alice",
                    "section": "Ladies",
                    "role": "sales person",
                    "items_moved": "0",
                    "assisting": "0",
                    "arrangement_score": "4",
                }],
            },
            roster=["Alice"],
            sections=["Ladies"],
            attendance={"Alice": "off"},
        )


def test_staff_performance_score_averages_use_scored_present_and_late_staff():
    report = validate_staff_performance(
        {
            "report_date": date.today().isoformat(),
            "staff": [
                {
                    "staff_name": "Alice", "section": "Ladies", "role": "sales person",
                    "items_moved": "2", "assisting": "1",
                    "arrangement_score": "5", "display_score": "4", "performance_score": "3",
                },
                {
                    "staff_name": "Bob", "section": "Ladies", "role": "sales person",
                    "items_moved": "1", "assisting": "2",
                    "arrangement_score": "3", "display_score": "", "performance_score": "5",
                },
                {
                    "staff_name": "Cara", "section": "Ladies", "role": "sales person",
                    "items_moved": "0", "assisting": "0",
                    "arrangement_score": "0", "display_score": "0", "performance_score": "0",
                },
            ],
        },
        roster=["Alice", "Bob", "Cara"],
        sections=["Ladies"],
        attendance={"Alice": "present", "Bob": "late", "Cara": "off"},
    )

    assert report.metrics == {
        "total_items_moved": 3,
        "total_assisting": 3,
        "staff_count": 3,
        "avg_arrangement": 4.0,
        "avg_display": 4.0,
        "avg_performance": 4.0,
        "scored_staff_count": 2,
    }


def test_staff_performance_service_sections_are_valid_and_section_stays_strict():
    report = validate_staff_performance(
        {
            "report_date": date.today().isoformat(),
            "staff": [
                {
                    "staff_name": "Cashier",
                    "section": "till",
                    "role": "cashier",
                    "items_moved": "0",
                    "assisting": "2",
                },
                {
                    "staff_name": "Till Monitor",
                    "section": "till",
                    "role": "till monitor",
                    "items_moved": "0",
                    "assisting": "1",
                },
                {
                    "staff_name": "Supervisor",
                    "section": "supervision",
                    "role": "supervisor",
                    "items_moved": "0",
                    "assisting": "3",
                },
                {
                    "staff_name": "Main Guard",
                    "section": "door",
                    "role": "door guard (main)",
                    "items_moved": "0",
                    "assisting": "0",
                },
                {
                    "staff_name": "Pricing Assistant",
                    "section": "pricing_room",
                    "role": "pricing room",
                    "items_moved": "0",
                    "assisting": "7",
                },
            ],
        },
        roster=["Cashier", "Till Monitor", "Supervisor", "Main Guard", "Pricing Assistant"],
        sections=["Ladies", "door", "pricing_room", "till", "supervision"],
    )
    assert [line["section"] for line in report.lines] == [
        "till",
        "till",
        "supervision",
        "door",
        "pricing_room",
    ]

    for role in ("cashier", "till monitor", "supervisor", "door guard (main)", "pricing clerk"):
        with pytest.raises(SubmissionError, match="Staff row 1 section"):
            validate_staff_performance(
                {
                    "report_date": date.today().isoformat(),
                    "staff": [{
                        "staff_name": "Worker",
                        "role": role,
                        "section": "not_a_section",
                        "items_moved": "1",
                        "assisting": "0",
                    }],
                },
                roster=["Worker"],
                sections=["Ladies", "door", "pricing_room", "till", "supervision"],
            )


def test_staff_performance_sales_section_is_product_and_none_section_is_optional():
    base = {
        "staff_name": "Worker",
        "items_moved": "1",
        "assisting": "0",
    }
    sections = ["Ladies", "door", "pricing_room", "till", "supervision"]

    with pytest.raises(SubmissionError, match="Staff row 1 section"):
        validate_staff_performance(
            {
                "report_date": date.today().isoformat(),
                "staff": [{**base, "role": "sales person", "section": ""}],
            },
            roster=["Worker"],
            sections=sections,
        )
    with pytest.raises(SubmissionError, match="must be a product section"):
        validate_staff_performance(
            {
                "report_date": date.today().isoformat(),
                "staff": [{**base, "role": "sales person", "section": "till"}],
            },
            roster=["Worker"],
            sections=sections,
        )

    sales_report = validate_staff_performance(
        {
            "report_date": date.today().isoformat(),
            "staff": [{**base, "role": "sales person", "section": "Ladies"}],
        },
        roster=["Worker"],
        sections=sections,
    )
    none_report = validate_staff_performance(
        {
            "report_date": date.today().isoformat(),
            "staff": [{**base, "role": "none", "section": ""}],
        },
        roster=["Worker"],
        sections=sections,
    )
    assert sales_report.lines[0]["section"] == "Ladies"
    assert none_report.lines[0]["section"] is None

    with pytest.raises(SubmissionError, match="Staff row 1 section"):
        validate_staff_performance(
            {
                "report_date": date.today().isoformat(),
                "staff": [{**base, "role": "none", "section": "not_a_section"}],
            },
            roster=["Worker"],
            sections=sections,
        )


def test_service_section_importer_is_uniform_append_only_and_idempotent(tmp_path):
    originals = {}
    section_root = tmp_path / "config" / "sections"
    section_root.mkdir(parents=True)
    for branch in SERVICE_SECTION_BRANCHES:
        source = (
            f"branch: {branch}\nsections:\n  hr_attendance: []\n"
            f"  hr_performance:\n    - product_{branch}\n"
        )
        originals[branch] = source
        (section_root / f"{branch}.yaml").write_text(source, encoding="utf-8")

    first = add_staff_performance_service_sections(tmp_path)
    second = add_staff_performance_service_sections(tmp_path)

    assert first == {branch: 4 for branch in SERVICE_SECTION_BRANCHES}
    assert second == {branch: 0 for branch in SERVICE_SECTION_BRANCHES}
    for branch in SERVICE_SECTION_BRANCHES:
        path = section_root / f"{branch}.yaml"
        updated = path.read_text(encoding="utf-8")
        assert updated.startswith(originals[branch])
        rows = yaml.safe_load(updated)["sections"]["hr_performance"]
        canonicals = [row if isinstance(row, str) else row["canonical"] for row in rows]
        assert canonicals == [f"product_{branch}", "door", "pricing_room", "till", "supervision"]
        assert all(canonicals.count(section) == 1 for section in ("door", "pricing_room", "till", "supervision"))


def test_all_branch_service_sections_and_dropdown_labels_are_uniform(capture_app):
    assert set(STAFF_PERFORMANCE_ROLE_SECTIONS) == STAFF_ROLES - {"sales person", "none"}
    repository = Path(__file__).resolve().parents[1]
    masters = MasterData(repository)
    for branch in SERVICE_SECTION_BRANCHES:
        assert masters.sections(branch)[-4:] == ["door", "pricing_room", "till", "supervision"]
        assert masters.section_choices(branch)[-4:] == [
            {"canonical": "door", "label": "Doorman / Door Woman"},
            {"canonical": "pricing_room", "label": "Pricing Room"},
            {"canonical": "till", "label": "Till / Cashier"},
            {"canonical": "supervision", "label": "Supervision / Floor"},
        ]

    client = capture_app.test_client()
    assert _login(client).status_code == 302
    page = client.get("/forms/staff-performance")
    assert page.status_code == 200
    assert b'data-default-section="door"' in page.data
    assert b'data-default-section="pricing_room"' in page.data
    assert b'data-default-section="till"' in page.data
    assert b'data-default-section="supervision"' in page.data
    assert b'<option value="door">Doorman / Door Woman</option>' in page.data
    assert b'<option value="pricing_room">Pricing Room</option>' in page.data
    assert b'<option value="till">Till / Cashier</option>' in page.data
    assert b'<option value="supervision">Supervision / Floor</option>' in page.data
    assert b'name="arrangement_score"' in page.data
    assert b'name="display_score"' in page.data
    assert b'name="performance_score"' in page.data
    assert b"Items sold / moved" in page.data
    assert b"Items assisting" in page.data


def test_mixed_product_and_service_report_submits_and_renders_via_history(capture_app):
    runner = capture_app.test_cli_runner()
    assert runner.invoke(args=["import-staff"]).exit_code == 0
    store: CaptureStore = capture_app.extensions["capture_store"]
    for full_name, role in (
        ("Carol Pricing", "pricing room"),
        ("Dave Seller", "sales person"),
        ("Erin Till Monitor", "till monitor"),
        ("Frank Door", "door guard (small)"),
        ("Grace No Role", "none"),
    ):
        store.create_staff(
            full_name=full_name,
            branch="waigani",
            role=role,
            valid_branches=["waigani", "bena_road"],
            actor_user_id=None,
        )
    client = capture_app.test_client()
    assert _login(client).status_code == 302
    response = client.post(
        "/forms/staff-performance",
        data={
            "_csrf": _csrf(client, "/forms/staff-performance"),
            "report_date": date.today().isoformat(),
            "staff_name": [
                "Dave Seller", "Bob Cashier", "Erin Till Monitor", "Alice Supervisor",
                "Frank Door", "Carol Pricing", "Grace No Role",
            ],
            "staff_role": [
                "sales person", "cashier", "till monitor", "supervisor",
                "door guard (small)", "pricing room", "none",
            ],
            "section": ["Ladies", "till", "till", "supervision", "door", "pricing_room", ""],
            "items_moved": ["10", "0", "0", "0", "0", "0", "0"],
            "assisting": ["1", "2", "1", "3", "0", "4", "0"],
            "arrangement_score": ["5", "4", "", "3", "", "", ""],
            "display_score": ["4", "3", "", "5", "", "", ""],
            "performance_score": ["3", "5", "", "4", "", "", ""],
        },
        follow_redirects=False,
    )
    assert response.status_code == 302
    report_id = response.headers["Location"].split("/")[2]

    history = client.get("/history")
    detail = client.get(f"/reports/{report_id}")
    confirmation = client.get(f"/submissions/{report_id}/confirmed")
    assert history.status_code == detail.status_code == confirmation.status_code == 200
    assert report_id.encode() in history.data
    assert b'"section": "Ladies"' in detail.data
    assert detail.data.count(b'"section": "till"') == 2
    assert b'"section": "supervision"' in detail.data
    assert b'"section": "door"' in detail.data
    assert b'"section": "pricing_room"' in detail.data
    assert b'"section": null' in detail.data
    assert b'"arrangement_score": 5' in detail.data
    assert b'"display_score": 4' in detail.data
    assert b'"performance_score": 3' in detail.data
    assert b"Average arrangement" in detail.data
    assert b"Average display" in confirmation.data
    assert b"Average performance" in confirmation.data


def test_old_scoreless_staff_performance_record_renders_in_history_and_confirmation(capture_app):
    store: CaptureStore = capture_app.extensions["capture_store"]
    viewer = store.authenticate("alice", "safe-password-123")
    old_report = ValidatedReport(
        report_type="hr_performance",
        report_date=date.today().isoformat(),
        lines=({
            "record_number": 1,
            "staff_name": "Bob Cashier",
            "section": "till",
            "role": "cashier",
            "items_moved": 2,
            "assisting_count": 1,
            "attendance_status": "present",
        },),
        metrics={"total_items_moved": 2, "total_assisting": 1, "staff_count": 1},
        details={},
    )
    report_id = store.submit(
        [old_report], branch="waigani", submitted_by=viewer["user_id"]
    )[0]
    client = capture_app.test_client()
    assert _login(client).status_code == 302

    history = client.get("/history")
    detail = client.get(f"/reports/{report_id}")
    confirmation = client.get(f"/submissions/{report_id}/confirmed")

    assert history.status_code == detail.status_code == confirmation.status_code == 200
    assert report_id.encode() in history.data
    assert b"Average arrangement" in detail.data
    assert b"Scored staff" in confirmation.data


def test_appraisal_scores_stay_out_of_signal_outbox_and_structured_pipeline(capture_app):
    report = validate_staff_performance(
        {
            "report_date": date.today().isoformat(),
            "staff": [{
                "staff_name": "Bob Cashier",
                "section": "till",
                "role": "cashier",
                "items_moved": "2",
                "assisting": "1",
                "arrangement_score": "5",
                "display_score": "4",
                "performance_score": "3",
            }],
        },
        roster=["Bob Cashier"],
        sections=["till"],
        attendance={"Bob Cashier": "present"},
    )
    store: CaptureStore = capture_app.extensions["capture_store"]
    viewer = store.authenticate("alice", "safe-password-123")
    report_id = store.submit(
        [report], branch="waigani", submitted_by=viewer["user_id"]
    )[0]

    stored = store.get_report(report_id, viewer=viewer)
    outbox_event = json.loads(store.pending_outbox()[0]["payload_json"])
    structured = build_structured_record({
        **outbox_event,
        "lines": list(report.lines),
        "metrics": report.metrics,
    })
    forbidden = {
        "arrangement_score", "display_score", "performance_score",
        "avg_arrangement", "avg_display", "avg_performance", "scored_staff_count",
    }

    assert stored["lines"][0]["arrangement_score"] == 5
    assert stored["metrics"]["avg_performance"] == 3.0
    assert forbidden.isdisjoint(outbox_event["lines"][0])
    assert forbidden.isdisjoint(outbox_event["metrics"])
    assert forbidden.isdisjoint(structured["items"][0])
    assert forbidden.isdisjoint(structured["metrics"])
    assert structured["items"][0]["activity_score"] == 2


def test_attendance_form_offers_new_choices_and_non_blocking_suspension_reminder(capture_app):
    assert capture_app.test_cli_runner().invoke(args=["import-staff"]).exit_code == 0
    store: CaptureStore = capture_app.extensions["capture_store"]
    before_staff = store.list_staff(branch="waigani")
    client = capture_app.test_client()
    assert _login(client).status_code == 302
    page = client.get("/forms/attendance")

    assert page.status_code == 200
    for status in (
        "present",
        "late",
        "absent_with_notice",
        "absent_without_notice",
        "on_suspension",
        "sick",
        "leave",
        "off",
    ):
        assert f'<option value="{status}">'.encode() in page.data
    assert b'<option value="absent">' not in page.data
    assert b'<option value="terminate">' not in page.data
    assert b'<option value="layoff">' not in page.data
    assert b"triggers a 3-day suspension" in page.data
    assert b"No certificate sighted" in page.data
    assert b"no diagnosis or medical condition" in page.data

    response = client.post(
        "/forms/attendance",
        data={
            "_csrf": _csrf(client, "/forms/attendance"),
            "report_date": date.today().isoformat(),
            "attendance_name": ["Alice Supervisor", "Bob Cashier"],
            "attendance_status": ["absent_without_notice", "late"],
            "certificate_sighted": ["", ""],
            "certificate_note": ["", ""],
        },
        follow_redirects=False,
    )

    assert response.status_code == 302
    assert "pipeline_failed=0" in response.headers["Location"]
    report_id = response.headers["Location"].split("/")[2]
    viewer = store.authenticate("alice", "safe-password-123")
    report = store.get_report(report_id, viewer=viewer)
    assert [line["status"] for line in report["lines"]] == ["absent_without_notice", "late"]
    assert store.list_staff(branch="waigani") == before_staff
    assert store.attendance_for("waigani", (date.today() + timedelta(days=1)).isoformat()) == {}


@pytest.mark.parametrize(("sighted", "expected"), [("yes", True), ("no", False)])
def test_attendance_form_stores_sick_attestation_without_medical_details(capture_app, sighted, expected):
    client = capture_app.test_client()
    assert _login(client).status_code == 302
    response = client.post(
        "/forms/attendance",
        data={
            "_csrf": _csrf(client, "/forms/attendance"),
            "report_date": date.today().isoformat(),
            "attendance_name": ["Alice Supervisor", "Bob Cashier"],
            "attendance_status": ["sick", "present"],
            "certificate_sighted": [sighted, ""],
            "certificate_note": ["Dr Example, 22 July", ""],
            "diagnosis": "must not be stored",
        },
        follow_redirects=False,
    )

    assert response.status_code == 302
    report_id = response.headers["Location"].split("/")[2]
    store: CaptureStore = capture_app.extensions["capture_store"]
    report = store.get_report(report_id, viewer=store.authenticate("alice", "safe-password-123"))
    assert report["lines"][0]["certificate_sighted"] is expected
    assert report["lines"][0]["certificate_note"] == "Dr Example, 22 July"
    assert "diagnosis" not in json.dumps(report)
    assert "certificate_sighted" not in report["lines"][1]


def test_legacy_absent_report_still_renders_with_a_friendly_label(capture_app):
    store: CaptureStore = capture_app.extensions["capture_store"]
    report = validate_attendance(
        {
            "report_date": date.today().isoformat(),
            "statuses": {"Alice Supervisor": "absent", "Bob Cashier": "off"},
        },
        roster=["Alice Supervisor", "Bob Cashier"],
    )
    viewer = store.authenticate("alice", "safe-password-123")
    report_id = store.submit([report], branch="waigani", submitted_by=viewer["user_id"])[0]
    client = capture_app.test_client()
    assert _login(client).status_code == 302

    history = client.get("/history")
    detail = client.get(f"/reports/{report_id}")
    assert history.status_code == detail.status_code == 200
    assert report_id.encode() in history.data
    assert b"Absent (legacy)" in detail.data


def test_store_versions_reports_and_preserves_zero_quantity(capture_app):
    store: CaptureStore = capture_app.extensions["capture_store"]
    user = store.authenticate("peter", "safe-password-456")
    report = validate_bales(
        {
            "report_date": date.today().isoformat(),
            "bales": [{"item": "Premium Bale", "weight": "0", "qty": "0", "amount": "0"}],
        },
        product_master=["Premium Bale"],
    )
    first_id = store.submit([report], branch="waigani", submitted_by=user["user_id"])[0]
    with store.connect() as connection:
        indexed = connection.execute(
            "SELECT quantity,weight_grams,amount_minor FROM report_lines WHERE report_id=?", (first_id,)
        ).fetchone()
    assert tuple(indexed) == (0, 0, 0)

    second_id = store.submit(
        [report],
        branch="waigani",
        submitted_by=user["user_id"],
        supersedes={"pricing_stock_release": first_id},
        change_reason="Confirmed zero-release day.",
    )[0]
    current = store.get_report(second_id, viewer=user)
    old = store.get_report(first_id, viewer=user)
    assert current["version"] == 2 and current["status"] == "current"
    assert old["status"] == "superseded"
    assert len(store.pending_outbox()) == 2


def test_authenticated_form_submission_materializes_via_outbox(capture_app, tmp_path):
    client = capture_app.test_client()
    assert _login(client).status_code == 302
    token = _csrf(client, "/forms/sales")
    response = client.post(
        "/forms/sales",
        data={
            "_csrf": token,
            "report_date": date.today().isoformat(),
            "till_label": "Till 1",
            "cashier": "Bob Cashier",
            "assistant": "",
            "cash": "100.00",
            "card": "25.00",
            "z_reading": "125.00",
            "over_short_reason": "",
            "main_door": "20",
            "served": "10",
            "staff_on_duty": "2",
            "labour_hours": "16",
            "balanced_by": "Alice Supervisor",
            "notes": "",
            "staffing_issue": "none",
            "stock_issue": "no",
            "pricing_issue": "no",
            "exceptions_escalated": "None",
            "supervisor_confirmation": "on",
        },
        follow_redirects=False,
    )
    assert response.status_code == 302
    store: CaptureStore = capture_app.extensions["capture_store"]
    assert store.pending_outbox() == []
    records = list((tmp_path / "records" / "structured").rglob("*.json"))
    assert any(path.name == f"{date.today().isoformat()}.json" for path in records)

    client.post("/logout", data={"_csrf": _csrf(client)})
    assert _login(client, "peter", "safe-password-456").status_code == 302
    assert client.get("/forms/sales").status_code == 403


def test_csrf_duplicate_user_cli_and_xlsx(capture_app):
    client = capture_app.test_client()
    _login(client)
    assert client.post("/logout", data={"_csrf": "wrong"}).status_code == 400

    runner = capture_app.test_cli_runner()
    created = runner.invoke(
        args=["create-admin", "--full-name", "Ops Admin", "--username", "ops", "--password", "admin-password-123"]
    )
    assert created.exit_code == 0
    duplicate = runner.invoke(
        args=["create-admin", "--full-name", "Other Admin", "--username", "OPS", "--password", "admin-password-456"]
    )
    assert duplicate.exit_code != 0
    assert "already in use" in str(duplicate.exception)

    content = xlsx_workbook(tabular_reports([]))
    with ZipFile(BytesIO(content)) as archive:
        assert "xl/workbook.xml" in archive.namelist()
        assert len([name for name in archive.namelist() if name.startswith("xl/worksheets/")]) == 5


def test_new_user_is_forced_to_change_password_and_old_sessions_die(capture_app):
    store: CaptureStore = capture_app.extensions["capture_store"]
    user_id = store.create_user(
        full_name="New Pricing Clerk",
        username="new-clerk",
        password="temporary-pass-123",
        role="pricing_clerk",
        branch="waigani",
        actor_user_id=None,
    )
    client = capture_app.test_client()
    other_client = capture_app.test_client()
    login = _login(client, "new-clerk", "temporary-pass-123")
    assert login.headers["Location"].endswith("/account/password")
    assert _login(other_client, "new-clerk", "temporary-pass-123").status_code == 302

    blocked = client.get("/forms/bales")
    assert blocked.status_code == 302
    assert blocked.headers["Location"].endswith("/account/password")

    token = _csrf(client, "/account/password")
    wrong_current = client.post(
        "/account/password",
        data={
            "_csrf": token,
            "current_password": "incorrect-current-password",
            "new_password": "replacement-pass-123",
            "confirm_password": "replacement-pass-123",
        },
    )
    assert wrong_current.status_code == 400
    short = client.post(
        "/account/password",
        data={
            "_csrf": token,
            "current_password": "temporary-pass-123",
            "new_password": "too-short",
            "confirm_password": "too-short",
        },
    )
    assert short.status_code == 400

    changed = client.post(
        "/account/password",
        data={
            "_csrf": token,
            "current_password": "temporary-pass-123",
            "new_password": "replacement-pass-123",
            "confirm_password": "replacement-pass-123",
        },
        follow_redirects=False,
    )
    assert changed.status_code == 302
    assert client.get("/forms/bales").status_code == 200
    assert other_client.get("/").headers["Location"].startswith("/login")
    assert store.authenticate("new-clerk", "temporary-pass-123") is None
    assert store.authenticate("new-clerk", "replacement-pass-123")["must_change_password"] == 0
    with store.connect() as connection:
        audit = connection.execute(
            "SELECT actor_user_id,detail_json FROM audit_log WHERE action='password_changed' ORDER BY at DESC LIMIT 1"
        ).fetchone()
    assert audit["actor_user_id"] == user_id
    assert json.loads(audit["detail_json"])["target_user_id"] == user_id


def test_admin_reset_is_authorized_temporary_and_audited(capture_app):
    store: CaptureStore = capture_app.extensions["capture_store"]
    admin_id = store.create_user(
        full_name="Ops Admin",
        username="ops-admin",
        password="admin-initial-pass",
        role="admin",
        branch=None,
        actor_user_id=None,
    )
    with store.connect() as connection:
        connection.execute("UPDATE users SET must_change_password=0 WHERE user_id=?", (admin_id,))
        target_id = connection.execute("SELECT user_id FROM users WHERE username='peter'").fetchone()["user_id"]

    target_client = capture_app.test_client()
    assert _login(target_client, "peter", "safe-password-456").status_code == 302
    non_admin = capture_app.test_client()
    assert _login(non_admin).status_code == 302
    rejected = non_admin.post(
        "/admin/users",
        data={
            "_csrf": _csrf(non_admin),
            "action": "reset_password",
            "user_id": target_id,
            "password": "unauthorized-pass-123",
        },
    )
    assert rejected.status_code == 403

    admin = capture_app.test_client()
    assert _login(admin, "ops-admin", "admin-initial-pass").status_code == 302
    token = _csrf(admin, "/admin/users")
    short = admin.post(
        "/admin/users",
        data={"_csrf": token, "action": "reset_password", "user_id": target_id, "password": "short"},
    )
    assert short.status_code == 200
    reset = admin.post(
        "/admin/users",
        data={
            "_csrf": token,
            "action": "reset_password",
            "user_id": target_id,
            "password": "temporary-reset-123",
        },
        follow_redirects=False,
    )
    assert reset.status_code == 302
    assert target_client.get("/").headers["Location"].startswith("/login")
    assert store.authenticate("peter", "safe-password-456") is None
    assert store.authenticate("peter", "temporary-reset-123")["must_change_password"] == 1
    with store.connect() as connection:
        audit = connection.execute(
            "SELECT actor_user_id,detail_json FROM audit_log WHERE action='password_reset' ORDER BY at DESC LIMIT 1"
        ).fetchone()
    assert audit["actor_user_id"] == admin_id
    assert json.loads(audit["detail_json"])["target_user_id"] == target_id


def test_cli_set_password_invalidates_sessions_and_identifies_cli_actor(capture_app):
    store: CaptureStore = capture_app.extensions["capture_store"]
    client = capture_app.test_client()
    assert _login(client, "peter", "safe-password-456").status_code == 302
    runner = capture_app.test_cli_runner()
    short = runner.invoke(args=["set-password", "--username", "peter"], input="short\nshort\n")
    assert short.exit_code != 0
    changed = runner.invoke(
        args=["set-password", "--username", "peter"],
        input="recovery-password-123\nrecovery-password-123\n",
    )
    assert changed.exit_code == 0
    assert client.get("/").headers["Location"].startswith("/login")
    assert store.authenticate("peter", "safe-password-456") is None
    user = store.authenticate("peter", "recovery-password-123")
    assert user["must_change_password"] == 1
    with store.connect() as connection:
        audit = connection.execute(
            "SELECT actor_user_id,detail_json FROM audit_log WHERE action='password_reset' ORDER BY at DESC LIMIT 1"
        ).fetchone()
    detail = json.loads(audit["detail_json"])
    assert audit["actor_user_id"] is None
    assert detail == {"actor": "cli", "target_user_id": user["user_id"]}


def test_password_flag_migration_is_idempotent_and_preserves_existing_users(tmp_path):
    database = tmp_path / "legacy.sqlite3"
    connection = sqlite3.connect(database)
    connection.execute(
        "CREATE TABLE users (user_id TEXT PRIMARY KEY,full_name TEXT NOT NULL,username TEXT NOT NULL UNIQUE,"
        "password_hash TEXT NOT NULL,role TEXT NOT NULL,branch TEXT,is_active INTEGER NOT NULL DEFAULT 1,"
        "created_at TEXT NOT NULL,deactivated_at TEXT)"
    )
    connection.execute(
        "INSERT INTO users (user_id,full_name,username,password_hash,role,branch,is_active,created_at,deactivated_at) "
        "VALUES ('legacy-admin','Legacy Admin','admin@taop','not-used','admin',NULL,1,'2026-01-01',NULL)"
    )
    connection.commit()
    connection.close()

    store = CaptureStore(database)
    store.initialize()
    store.initialize()
    with store.connect() as migrated:
        columns = [row["name"] for row in migrated.execute("PRAGMA table_info(users)")]
        existing = migrated.execute(
            "SELECT username,must_change_password FROM users WHERE user_id='legacy-admin'"
        ).fetchone()
    assert columns.count("must_change_password") == 1
    assert tuple(existing) == ("admin@taop", 0)


def test_staff_import_is_idempotent_and_db_roster_is_authoritative(capture_app):
    runner = capture_app.test_cli_runner()
    first = runner.invoke(args=["import-staff"])
    second = runner.invoke(args=["import-staff"])
    assert first.exit_code == second.exit_code == 0
    assert "Imported 2 staff; 0 already existed." in first.output
    assert "Imported 0 staff; 2 already existed." in second.output

    store: CaptureStore = capture_app.extensions["capture_store"]
    masters: MasterData = capture_app.extensions["capture_masters"]
    with store.connect() as connection:
        rows = connection.execute(
            "SELECT full_name,employment_status,employee_number,is_active FROM staff ORDER BY full_name"
        ).fetchall()
    assert [row["full_name"] for row in rows] == ["Alice Supervisor", "Bob Cashier"]
    assert all(tuple(row)[1:] == ("active", None, 1) for row in rows)

    bob_id = next(item["staff_id"] for item in store.list_staff() if item["full_name"] == "Bob Cashier")
    store.set_staff_active(bob_id, is_active=False, actor_user_id=None)
    assert masters.staff("waigani") == ["Alice Supervisor"]
    assert masters.staff("bena_road") == []

    third = runner.invoke(args=["import-staff"])
    assert third.exit_code == 0
    assert masters.staff("waigani") == ["Alice Supervisor"]


def test_current_staff_seed_counts_match_reconciled_rosters(tmp_path):
    root = Path(__file__).resolve().parents[1]
    store = CaptureStore(tmp_path / "staff-counts.sqlite3")
    store.initialize()
    masters = MasterData(root, store.path)
    first = store.import_staff(masters.staff_seed(), valid_branches=masters.branches())
    second = store.import_staff(masters.staff_seed(), valid_branches=masters.branches())
    assert first["inserted"] == 98
    assert second == {"inserted": 0, "existing": 98}
    assert {branch: len(store.active_staff(branch)) for branch in masters.branches()} == {
        "waigani": 26,
        "bena_road": 27,
        "lae_malaita": 27,
        "lae_5th_street": 18,
    }


def test_admin_staff_add_confirm_rename_transfer_and_audit(capture_app):
    assert capture_app.test_cli_runner().invoke(args=["import-staff"]).exit_code == 0
    store: CaptureStore = capture_app.extensions["capture_store"]
    masters: MasterData = capture_app.extensions["capture_masters"]
    admin_id = _create_admin(capture_app)
    admin = capture_app.test_client()
    assert _login(admin, "ops-admin", "admin-initial-pass").status_code == 302
    token = _csrf(admin, "/admin/staff")

    user = store.authenticate("alice", "safe-password-123")
    historical = validate_attendance(
        {
            "report_date": date.today().isoformat(),
            "statuses": {"Alice Supervisor": "present", "Bob Cashier": "off"},
        },
        roster=masters.staff("waigani"),
    )
    report_id = store.submit([historical], branch="waigani", submitted_by=user["user_id"])[0]

    added = admin.post(
        "/admin/staff",
        data={
            "_csrf": token,
            "action": "add",
            "full_name": "Carol New",
            "branch": "waigani",
            "role": "",
        },
    )
    assert added.status_code == 302
    carol = next(item for item in store.list_staff() if item["full_name"] == "Carol New")
    assert (carol["employment_status"], carol["employee_number"], carol["is_active"]) == (
        "probation", None, 1,
    )
    assert "Carol New" in masters.staff("waigani")

    missing_number = admin.post(
        "/admin/staff",
        data={
            "_csrf": token,
            "action": "update",
            "staff_id": carol["staff_id"],
            "full_name": "Carol New",
            "branch": "waigani",
            "role": "",
            "employment_status": "active",
            "employee_number": "",
        },
    )
    assert missing_number.status_code == 200
    assert b"required to confirm" in missing_number.data

    duplicate = admin.post(
        "/admin/staff",
        data={
            "_csrf": token,
            "action": "add",
            "full_name": "alice supervisor",
            "branch": "waigani",
            "role": "",
        },
    )
    assert duplicate.status_code == 200
    assert b"already exists" in duplicate.data

    confirmed = admin.post(
        "/admin/staff",
        data={
            "_csrf": token,
            "action": "update",
            "staff_id": carol["staff_id"],
            "full_name": "Carol New",
            "branch": "waigani",
            "role": "",
            "employment_status": "active",
            "employee_number": "ABLE-001",
        },
    )
    assert confirmed.status_code == 302

    admin.post(
        "/admin/staff",
        data={
            "_csrf": token,
            "action": "add",
            "full_name": "Dana New",
            "branch": "waigani",
            "role": "",
        },
    )
    dana = next(item for item in store.list_staff() if item["full_name"] == "Dana New")
    duplicate_number = admin.post(
        "/admin/staff",
        data={
            "_csrf": token,
            "action": "update",
            "staff_id": dana["staff_id"],
            "full_name": "Dana New",
            "branch": "waigani",
            "role": "",
            "employment_status": "active",
            "employee_number": "ABLE-001",
        },
    )
    assert duplicate_number.status_code == 200
    assert b"already assigned" in duplicate_number.data

    alice = next(item for item in store.list_staff() if item["full_name"] == "Alice Supervisor")
    changed = admin.post(
        "/admin/staff",
        data={
            "_csrf": token,
            "action": "update",
            "staff_id": alice["staff_id"],
            "full_name": "Alicia Supervisor",
            "branch": "bena_road",
            "role": "Store Lead",
            "employment_status": "active",
            "employee_number": "",
        },
    )
    assert changed.status_code == 302
    assert "Alicia Supervisor" in masters.staff("bena_road")
    assert "Alice Supervisor" not in masters.staff("waigani")

    with store.connect() as connection:
        old_names = [
            json.loads(row["payload_json"])["staff_name"]
            for row in connection.execute(
                "SELECT payload_json FROM report_lines WHERE report_id=? ORDER BY sequence_no", (report_id,)
            )
        ]
        audits = connection.execute(
            "SELECT actor_user_id,action,detail_json FROM audit_log WHERE action LIKE 'staff_%'"
        ).fetchall()
    assert "Alice Supervisor" in old_names
    actions = {row["action"] for row in audits if row["actor_user_id"] == admin_id}
    assert {"staff_added", "staff_confirmed", "staff_renamed", "staff_transferred"} <= actions
    for row in audits:
        if row["actor_user_id"] == admin_id:
            detail = json.loads(row["detail_json"])
            assert detail["staff_id"]
            assert "before" in detail and "after" in detail
    assert len(store.pending_outbox()) == 1


def test_staff_retention_toggle_and_non_admin_authorization(capture_app):
    capture_app.test_cli_runner().invoke(args=["import-staff"])
    store: CaptureStore = capture_app.extensions["capture_store"]
    staff_id = store.list_staff(branch="waigani")[0]["staff_id"]
    admin_id = _create_admin(capture_app)

    with store.connect() as connection:
        with pytest.raises(sqlite3.IntegrityError, match="must be deactivated"):
            connection.execute("DELETE FROM staff WHERE staff_id=?", (staff_id,))

    for username, password in (
        ("alice", "safe-password-123"),
        ("peter", "safe-password-456"),
    ):
        client = capture_app.test_client()
        assert _login(client, username, password).status_code == 302
        assert client.get("/admin/staff").status_code == 403
        token = _csrf(client)
        for action in ("add", "update", "deactivate", "reactivate"):
            assert client.post(
                "/admin/staff",
                data={"_csrf": token, "action": action, "staff_id": staff_id},
            ).status_code == 403

    admin = capture_app.test_client()
    _login(admin, "ops-admin", "admin-initial-pass")
    token = _csrf(admin, "/admin/staff")
    assert admin.post(
        "/admin/staff",
        data={"_csrf": token, "action": "deactivate", "staff_id": staff_id},
    ).status_code == 302
    assert next(row for row in store.list_staff(branch="waigani") if row["staff_id"] == staff_id)["is_active"] == 0
    assert admin.post(
        "/admin/staff",
        data={"_csrf": token, "action": "reactivate", "staff_id": staff_id},
    ).status_code == 302
    assert next(row for row in store.list_staff(branch="waigani") if row["staff_id"] == staff_id)["is_active"] == 1
    with store.connect() as connection:
        actions = {
            row["action"]
            for row in connection.execute(
                "SELECT action FROM audit_log WHERE actor_user_id=?", (admin_id,)
            )
        }
    assert {"staff_deactivated", "staff_reactivated"} <= actions


def test_sick_leave_summary_counts_month_year_certificates_and_flags(capture_app):
    store, _ = _seed_sick_leave_reports(capture_app)
    policy = load_sick_leave_policy(capture_app.config["REPO_ROOT"])

    rows = sick_leave_summary(store, policy=policy, as_of=date(2026, 7, 22))
    by_name = {row["full_name"]: row for row in rows}

    assert (
        by_name["Alice Supervisor"]["sick_days_ytd"],
        by_name["Alice Supervisor"]["sick_days_month"],
        by_name["Alice Supervisor"]["sick_days_certified"],
        by_name["Alice Supervisor"]["sick_days_uncertified"],
        by_name["Alice Supervisor"]["flag"],
    ) == (6, 5, 5, 1, "entitlement_used")
    assert (
        by_name["Bob Cashier"]["sick_days_ytd"],
        by_name["Bob Cashier"]["sick_days_month"],
        by_name["Bob Cashier"]["flag"],
    ) == (5, 4, "approaching")
    assert (
        by_name["Carol Probation"]["sick_days_ytd"],
        by_name["Carol Probation"]["flag"],
    ) == (6, "probation_review")
    assert (
        by_name["Dana Probation"]["sick_days_ytd"],
        by_name["Dana Probation"]["sick_days_month"],
        by_name["Dana Probation"]["flag"],
    ) == (2, 1, "ok")
    assert by_name["Bob Cashier"]["sick_days_certified"] == 0
    assert by_name["Bob Cashier"]["sick_days_uncertified"] == 5


def test_sick_leave_policy_config_changes_flags(capture_app):
    store, _ = _seed_sick_leave_reports(capture_app)
    policy_path = Path(capture_app.config["REPO_ROOT"]) / "config" / "leave.yaml"
    policy_path.write_text(
        "annual_sick_allowance: 7\nleave_year: calendar\napproaching_threshold: 5\n",
        encoding="utf-8",
    )
    configured = load_sick_leave_policy(capture_app.config["REPO_ROOT"])

    rows = sick_leave_summary(store, policy=configured, as_of=date(2026, 7, 22))
    by_name = {row["full_name"]: row for row in rows}

    assert configured == SickLeavePolicy(7, "calendar", 5)
    assert by_name["Alice Supervisor"]["allowance"] == 7
    assert by_name["Alice Supervisor"]["flag"] == "approaching"
    assert by_name["Carol Probation"]["flag"] == "approaching"


def test_admin_sick_leave_view_is_confidential_and_read_only(capture_app):
    store, _ = _seed_sick_leave_reports(capture_app)

    for username, password in (
        ("alice", "safe-password-123"),
        ("peter", "safe-password-456"),
    ):
        client = capture_app.test_client()
        assert _login(client, username, password).status_code == 302
        assert client.get("/admin/leave").status_code == 403

    admin = capture_app.test_client()
    assert _login(admin, "ops-admin", "admin-initial-pass").status_code == 302

    with store.connect() as connection:
        before = {
            table: connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("reports", "report_lines", "report_status_events", "audit_log", "staff", "signal_outbox")
        }
        outbox_before = connection.execute(
            "SELECT outbox_id,state,payload_json FROM signal_outbox ORDER BY outbox_id"
        ).fetchall()

    page = admin.get("/admin/leave")
    assert page.status_code == 200
    assert b"HR-confidential" in page.data
    assert b"Able Payroll is the authoritative leave record" in page.data
    assert b"This year" in page.data

    with store.connect() as connection:
        after = {
            table: connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            for table in ("reports", "report_lines", "report_status_events", "audit_log", "staff", "signal_outbox")
        }
        outbox_after = connection.execute(
            "SELECT outbox_id,state,payload_json FROM signal_outbox ORDER BY outbox_id"
        ).fetchall()
    assert after == before
    assert [tuple(row) for row in outbox_after] == [tuple(row) for row in outbox_before]
