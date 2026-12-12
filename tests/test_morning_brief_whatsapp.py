"""Tests for the proactive WhatsApp CEO morning brief."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from io import BytesIO
import json
from pathlib import Path
from urllib import error

from scripts import morning_brief_whatsapp as morning_brief


REPORT_DATE = date(2026, 7, 26)
BRANCHES = ("bena_road", "lae_5th_street", "lae_malaita", "waigani")


def test_compute_brief_reuses_vital_few_values_and_handles_incomplete_data(
    tmp_path: Path,
) -> None:
    _seed_fixture(tmp_path, missing_current_branch="lae_malaita")

    brief = morning_brief.compute_brief(REPORT_DATE, root=tmp_path)

    assert brief.date_label == "Sun 26 Jul"
    assert brief.sales_and_trend == "K240 partial (▼40% vs 7-day avg)"
    assert brief.priority == "Waigani — Francis Ano: sales per labour hour breached."
    assert brief.watch == "Waigani: Sales per labour hour 60% below baseline."
    assert brief.completeness == "3/4 branches complete"
    assert all("\n" not in value for value in brief.variables())


def test_variable_formatting_collapses_whitespace_and_formats_full_sales(
    tmp_path: Path,
) -> None:
    _seed_fixture(tmp_path)

    brief = morning_brief.compute_brief(REPORT_DATE, root=tmp_path)
    manual = morning_brief.Brief(" Sun 26 Jul ", "K340", "First\n priority", "Watch\titem", "4/4")

    assert brief.sales_and_trend == "K340 (▼15% vs 7-day avg)"
    assert brief.completeness == "4/4 branches complete"
    assert manual.variables() == (
        "Sun 26 Jul",
        "K340",
        "First priority",
        "Watch item",
        "4/4",
    )


def test_morning_brief_only_expects_new_branch_from_active_from(tmp_path: Path) -> None:
    _seed_fixture(tmp_path)
    (tmp_path / "config" / "branches.yaml").write_text(
        "branches:\n"
        "  - slug: waigani\n"
        "  - slug: bena_road\n"
        "  - slug: lae_malaita\n"
        "  - slug: lae_5th_street\n"
        "  - slug: luvalave\n"
        "    name: LuvaLave\n"
        "    active_from: 2026-07-26\n",
        encoding="utf-8",
    )

    before = morning_brief.compute_brief(REPORT_DATE - timedelta(days=1), root=tmp_path)
    on_date = morning_brief.compute_brief(REPORT_DATE, root=tmp_path)

    assert before.completeness == "4/4 branches complete"
    assert on_date.completeness == "4/5 branches complete"
    assert on_date.sales_and_trend == "K340 partial (7-day avg unavailable)"


def test_template_payload_has_five_ordered_body_parameters() -> None:
    variables = ("date", "sales", "priority", "watch", "complete")

    payload = morning_brief.build_template_payload(
        recipient="67570000000",
        template_name="ceo_morning_brief",
        language="en_US",
        variables=variables,
    )

    assert payload == {
        "messaging_product": "whatsapp",
        "to": "67570000000",
        "type": "template",
        "template": {
            "name": "ceo_morning_brief",
            "language": {"code": "en_US"},
            "components": [
                {
                    "type": "body",
                    "parameters": [
                        {"type": "text", "text": value} for value in variables
                    ],
                }
            ],
        },
    }


def test_dry_run_prints_payload_writes_log_and_never_calls_http(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    _seed_fixture(tmp_path)
    monkeypatch.setenv("WHATSAPP_PHONE_NUMBER_ID", "phone-id-123")
    monkeypatch.setenv("WHATSAPP_BRIEF_RECIPIENTS", "67570000000,67571111111")
    monkeypatch.setenv("WHATSAPP_BRIEF_TEMPLATE", "ceo_morning_brief")
    monkeypatch.delenv("WHATSAPP_ACCESS_TOKEN", raising=False)
    monkeypatch.delenv("WHATSAPP_TEMPLATE_LANG", raising=False)

    def fail_urlopen(*args, **kwargs):
        raise AssertionError("dry-run must not make an HTTP call")

    monkeypatch.setattr(morning_brief.request, "urlopen", fail_urlopen)

    exit_code = morning_brief.main(
        ["--date", REPORT_DATE.isoformat(), "--dry-run"], repo_root=tmp_path
    )

    output = capsys.readouterr().out
    assert exit_code == 0
    assert output.count('"type": "template"') == 2
    assert output.count('"type": "text"') == 10
    assert '"code": "en_US"' in output
    assert '"text": "Waigani — Francis Ano: sales per labour hour breached."' in output
    assert '"text": "Priority: Waigani' not in output
    assert "status=dry-run" in output
    log_path = tmp_path / "reports" / "brief" / "2026-07-26.log"
    assert log_path.is_file()
    assert "WHATSAPP_ACCESS_TOKEN" not in log_path.read_text(encoding="utf-8")


def test_no_date_defaults_to_yesterday_in_png(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    _seed_fixture(tmp_path)
    monkeypatch.setenv("WHATSAPP_PHONE_NUMBER_ID", "phone-id-123")
    monkeypatch.setenv("WHATSAPP_BRIEF_RECIPIENTS", "67570000000")
    monkeypatch.setenv("WHATSAPP_BRIEF_TEMPLATE", "ceo_morning_brief")
    monkeypatch.delenv("WHATSAPP_ACCESS_TOKEN", raising=False)

    exit_code = morning_brief.main(
        ["--dry-run"],
        repo_root=tmp_path,
        now=datetime(2026, 7, 26, 20, 45, tzinfo=timezone.utc),
    )

    output = capsys.readouterr().out
    assert exit_code == 0
    assert "Morning CEO brief — 2026-07-26 (PNG)" in output
    assert "Date: Sun 26 Jul" in output
    assert "Completeness: 4/4 branches complete" in output


def test_live_run_posts_each_recipient_and_returns_nonzero_on_failure(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    _seed_fixture(tmp_path)
    monkeypatch.setenv("WHATSAPP_ACCESS_TOKEN", "secret-token")
    monkeypatch.setenv("WHATSAPP_PHONE_NUMBER_ID", "phone-id-123")
    monkeypatch.setenv("WHATSAPP_BRIEF_RECIPIENTS", "67570000000,67571111111")
    monkeypatch.setenv("WHATSAPP_BRIEF_TEMPLATE", "ceo_morning_brief")
    calls: list[object] = []

    class FakeResponse:
        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, traceback):
            return False

        def read(self) -> bytes:
            return b'{"messages":[{"id":"wamid.ok"}]}'

        def getcode(self) -> int:
            return 200

    def fake_urlopen(http_request, timeout):
        calls.append(http_request)
        if len(calls) == 2:
            raise error.HTTPError(
                http_request.full_url,
                400,
                "Bad Request",
                hdrs=None,
                fp=BytesIO(b'{"error":{"message":"template rejected"}}'),
            )
        return FakeResponse()

    monkeypatch.setattr(morning_brief.request, "urlopen", fake_urlopen)

    exit_code = morning_brief.main(
        ["--date", REPORT_DATE.isoformat()], repo_root=tmp_path
    )

    output = capsys.readouterr().out
    assert exit_code == 1
    assert len(calls) == 2
    assert calls[0].full_url == (
        "https://graph.facebook.com/v20.0/phone-id-123/messages"
    )
    assert calls[0].get_header("Authorization") == "Bearer secret-token"
    assert "status=200 result=sent" in output
    assert "status=400 result=failed" in output
    assert "secret-token" not in output


def _seed_fixture(root: Path, *, missing_current_branch: str | None = None) -> None:
    owner_path = root / "config" / "branches.yaml"
    owner_path.parent.mkdir(parents=True, exist_ok=True)
    (owner_path.parent / "branches.yaml").write_text(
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
    for offset in range(62, -1, -1):
        report_date = REPORT_DATE - timedelta(days=offset)
        for branch in BRANCHES:
            if report_date == REPORT_DATE and branch == missing_current_branch:
                continue
            sales = 40.0 if report_date == REPORT_DATE and branch == "waigani" else 100.0
            iso_date = report_date.isoformat()
            _write_json(
                root / "analytics" / "branch_daily" / branch / f"{iso_date}.json",
                {
                    "branch": branch,
                    "report_date": iso_date,
                    "gross_sales": sales,
                    "labor_hours": 10,
                    "traffic": 100,
                    "served": 80,
                    "active_staff_count": 10,
                    "total_items_moved": 80,
                    "total_assisting_count": 20,
                    "warnings": [],
                },
            )
            _write_json(
                root
                / "records"
                / "structured"
                / "hr_attendance"
                / branch
                / f"{iso_date}.json",
                {
                    "branch": branch,
                    "report_date": iso_date,
                    "status": "accepted",
                    "items": [
                        {"staff_name": f"Staff {index}", "status": "present"}
                        for index in range(1, 11)
                    ],
                    "warnings": [],
                },
            )


def _write_json(path: Path, payload: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
