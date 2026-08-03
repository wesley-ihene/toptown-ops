#!/usr/bin/env python3
"""Compute and send the previous PNG day's CEO brief as a WhatsApp template.

Business inputs are read from existing analytics and the Phase 1 vital-few
dashboard contract.  The only write is the cron-oriented brief log.
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import sys
from typing import Any
from urllib import error, request

from dotenv import load_dotenv

from analytics.ceo_vital_few import build_phase1_dashboard
from packages.branch_registry import active_branch_slugs
from packages.common.analytics_loader import load_branch_analytics
from packages.common.paths import REPO_ROOT


PNG_TIMEZONE = timezone(timedelta(hours=10))
GRAPH_API_VERSION = "v20.0"
SEND_TIMEOUT_SECONDS = 10
LOWER_IS_BAD_KPIS = {
    "attendance_rate",
    "conversion_rate",
    "sales_per_active_staff",
    "sales_per_labor_hour",
    "staff_productivity",
}


@dataclass(frozen=True, slots=True)
class Brief:
    """The five ordered WhatsApp template values."""

    date_label: str
    sales_and_trend: str
    priority: str
    watch: str
    completeness: str

    def variables(self) -> tuple[str, str, str, str, str]:
        return (
            _single_line(self.date_label),
            _single_line(self.sales_and_trend),
            _single_line(self.priority),
            _single_line(self.watch),
            _single_line(self.completeness),
        )


@dataclass(frozen=True, slots=True)
class WhatsAppConfig:
    access_token: str | None
    phone_number_id: str
    recipients: tuple[str, ...]
    template_name: str
    language: str


def yesterday_in_png(now: datetime | None = None) -> date:
    """Return yesterday's calendar date in Papua New Guinea (UTC+10)."""

    instant = now or datetime.now(timezone.utc)
    if instant.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    return instant.astimezone(PNG_TIMEZONE).date() - timedelta(days=1)


def compute_brief(report_date: date, *, root: str | Path = REPO_ROOT) -> Brief:
    """Build the brief from branch analytics and the vital-few contract."""

    dashboard = build_phase1_dashboard(report_date.isoformat(), root=root)
    totals = [
        _enterprise_sales(report_date - timedelta(days=offset), root=root)
        for offset in range(0, 8)
    ]
    current_total, current_sales_count, expected_count = totals[0]
    history = [
        total
        for total, count, expected in totals[1:]
        if total is not None and count == expected == expected_count
    ]
    trailing_average = (sum(history) / 7) if len(history) == 7 else None

    complete_count = _complete_branch_count(dashboard)
    return Brief(
        date_label=f"{report_date:%a} {report_date.day} {report_date:%b}",
        sales_and_trend=_format_sales_and_trend(
            current_total,
            trailing_average,
            sales_count=current_sales_count,
            expected_count=expected_count,
        ),
        priority=_priority_text(dashboard),
        watch=_watch_text(dashboard),
        completeness=f"{complete_count}/{expected_count} branches complete",
    )


def build_template_payload(
    *,
    recipient: str,
    template_name: str,
    language: str,
    variables: Sequence[str],
) -> dict[str, Any]:
    """Build one Meta Cloud API template payload with five body values."""

    if len(variables) != 5:
        raise ValueError("the morning brief template requires exactly 5 variables")
    return {
        "messaging_product": "whatsapp",
        "to": _required_single_line(recipient, "recipient"),
        "type": "template",
        "template": {
            "name": _required_single_line(template_name, "template name"),
            "language": {"code": _required_single_line(language, "template language")},
            "components": [
                {
                    "type": "body",
                    "parameters": [
                        {"type": "text", "text": _required_single_line(value, f"variable {index}")}
                        for index, value in enumerate(variables, start=1)
                    ],
                }
            ],
        },
    }


def send_template(
    *,
    config: WhatsAppConfig,
    payload: Mapping[str, Any],
) -> int:
    """POST one prepared template payload and return its HTTP status."""

    if config.access_token is None:
        raise ValueError("WHATSAPP_ACCESS_TOKEN is required for a live send")
    endpoint = (
        f"https://graph.facebook.com/{GRAPH_API_VERSION}/"
        f"{config.phone_number_id}/messages"
    )
    http_request = request.Request(
        endpoint,
        data=json.dumps(payload).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {config.access_token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    with request.urlopen(http_request, timeout=SEND_TIMEOUT_SECONDS) as response:
        response.read()
        return int(response.getcode())


def load_config(*, dry_run: bool) -> WhatsAppConfig:
    """Load and validate dedicated morning-brief configuration from env."""

    token = _optional_env("WHATSAPP_ACCESS_TOKEN")
    phone_number_id = _required_env("WHATSAPP_PHONE_NUMBER_ID")
    recipients = tuple(
        value.strip()
        for value in _required_env("WHATSAPP_BRIEF_RECIPIENTS").split(",")
        if value.strip()
    )
    if not recipients:
        raise ValueError("WHATSAPP_BRIEF_RECIPIENTS must contain at least one number")
    if not dry_run and token is None:
        raise ValueError("WHATSAPP_ACCESS_TOKEN is required for a live send")
    return WhatsAppConfig(
        access_token=token,
        phone_number_id=_required_single_line(phone_number_id, "phone number id"),
        recipients=tuple(_required_single_line(value, "recipient") for value in recipients),
        template_name=_required_single_line(
            _required_env("WHATSAPP_BRIEF_TEMPLATE"), "template name"
        ),
        language=_required_single_line(
            _optional_env("WHATSAPP_TEMPLATE_LANG") or "en_US", "template language"
        ),
    )


def write_log(
    report_date: date,
    lines: Sequence[str],
    *,
    root: str | Path = REPO_ROOT,
) -> Path:
    """Write the dated cron log without touching any business-data store."""

    log_dir = Path(root) / "reports" / "brief"
    log_dir.mkdir(parents=True, exist_ok=True)
    path = log_dir / f"{report_date.isoformat()}.log"
    path.write_text("\n".join(_single_line(line) for line in lines) + "\n", encoding="utf-8")
    return path


def main(
    argv: list[str] | None = None,
    *,
    repo_root: str | Path = REPO_ROOT,
    now: datetime | None = None,
) -> int:
    parser = argparse.ArgumentParser(
        description="Send the previous PNG day's vital-few CEO brief via WhatsApp."
    )
    parser.add_argument("--date", type=_iso_date, help="Target date (default: yesterday in PNG).")
    parser.add_argument(
        "--env-file",
        type=Path,
        help="Dedicated operator-supplied env file (existing process env takes precedence).",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print payloads without calling Meta.")
    args = parser.parse_args(argv)

    if args.env_file is not None:
        if not args.env_file.is_file():
            parser.error(f"env file not found: {args.env_file}")
        load_dotenv(args.env_file, override=False)

    report_date = args.date or yesterday_in_png(now)
    try:
        config = load_config(dry_run=args.dry_run)
        brief = compute_brief(report_date, root=repo_root)
        variables = brief.variables()
    except (OSError, ValueError) as exc:
        print(f"ERROR: {_single_line(str(exc))}", file=sys.stderr)
        return 2

    print(f"Morning CEO brief — {report_date.isoformat()} (PNG)")
    for label, value in zip(
        ("Date", "Sales", "Priority", "Watch", "Completeness"), variables
    ):
        print(f"{label}: {value}")

    log_lines = [
        f"Morning CEO brief — {report_date.isoformat()} (PNG)",
        *(f"variable_{index}={value}" for index, value in enumerate(variables, start=1)),
    ]
    any_failed = False
    for recipient in config.recipients:
        payload = build_template_payload(
            recipient=recipient,
            template_name=config.template_name,
            language=config.language,
            variables=variables,
        )
        if args.dry_run:
            print(f"Payload for {recipient}:")
            print(json.dumps(payload, indent=2, sort_keys=True, ensure_ascii=False))
            status_line = f"recipient={recipient} status=dry-run"
        else:
            try:
                status = send_template(config=config, payload=payload)
                status_line = f"recipient={recipient} status={status} result=sent"
            except error.HTTPError as exc:
                any_failed = True
                status_line = f"recipient={recipient} status={exc.code} result=failed"
            except (error.URLError, TimeoutError, OSError, ValueError):
                any_failed = True
                status_line = f"recipient={recipient} status=network-error result=failed"
        print(status_line)
        log_lines.append(status_line)

    try:
        log_path = write_log(report_date, log_lines, root=repo_root)
    except OSError as exc:
        print(f"ERROR: Could not write brief log: {_single_line(str(exc))}", file=sys.stderr)
        return 2
    print(f"Log: {log_path}")
    return 1 if any_failed else 0


def _enterprise_sales(
    report_date: date,
    *,
    root: str | Path,
) -> tuple[float | None, int, int]:
    branches = active_branch_slugs(report_date, root=root)
    values: list[float] = []
    for branch in branches:
        payload, _ = load_branch_analytics(
            "branch_daily",
            branch=branch,
            report_date=report_date.isoformat(),
            root=root,
        )
        value = _number(payload.get("gross_sales")) if isinstance(payload, Mapping) else None
        if value is not None:
            values.append(value)
    return (sum(values), len(values), len(branches)) if values else (None, 0, len(branches))


def _complete_branch_count(dashboard: Mapping[str, Any]) -> int:
    complete = 0
    for branch in dashboard.get("branches") or []:
        if not isinstance(branch, Mapping):
            continue
        by_id = {
            str(kpi.get("id")): kpi
            for kpi in branch.get("kpis") or []
            if isinstance(kpi, Mapping)
        }
        sales = _source_present(by_id.get("sales_per_labor_hour"), "sales")
        attendance = _source_present(by_id.get("attendance_rate"), "attendance")
        if sales and attendance:
            complete += 1
    return complete


def _source_present(kpi: object, source: str) -> bool:
    if not isinstance(kpi, Mapping):
        return False
    completeness = kpi.get("data_completeness")
    if not isinstance(completeness, Mapping):
        return False
    sources = completeness.get("sources_present")
    return bool(sources.get(source)) if isinstance(sources, Mapping) else False


def _priority_text(dashboard: Mapping[str, Any]) -> str:
    priority = dashboard.get("top_priority")
    if isinstance(priority, Mapping) and priority.get("message"):
        message = _single_line(str(priority["message"]))
        return message.removeprefix("Priority:").lstrip()
    return "No priority is available for this reporting date."


def _watch_text(dashboard: Mapping[str, Any]) -> str:
    candidates: list[tuple[float, str, str, str]] = []
    for branch in dashboard.get("branches") or []:
        if not isinstance(branch, Mapping):
            continue
        breached_ids = {
            str(item.get("kpi_id"))
            for item in branch.get("exceptions") or []
            if isinstance(item, Mapping)
        }
        for kpi in branch.get("kpis") or []:
            if not isinstance(kpi, Mapping):
                continue
            kpi_id = str(kpi.get("id") or "")
            if kpi_id not in LOWER_IS_BAD_KPIS or kpi_id not in breached_ids:
                continue
            value = _number(kpi.get("value"))
            target = kpi.get("target")
            baseline = _number(target.get("value")) if isinstance(target, Mapping) else None
            if value is None or baseline is None or baseline <= 0 or value >= baseline:
                continue
            gap = (baseline - value) / baseline * 100
            candidates.append(
                (
                    gap,
                    str(branch.get("scope_id") or ""),
                    str(branch.get("display_name") or branch.get("scope_id") or "Branch"),
                    str(kpi.get("label") or kpi_id),
                )
            )
    if not candidates:
        return "All branches in line with norm."
    gap, _, branch_name, label = sorted(
        candidates, key=lambda item: (-item[0], item[1], item[3])
    )[0]
    return f"{branch_name}: {label} {_format_percent(gap)} below baseline."


def _format_sales_and_trend(
    current: float | None,
    baseline: float | None,
    *,
    sales_count: int,
    expected_count: int,
) -> str:
    if current is None:
        return "Sales unavailable (7-day avg unavailable)"
    coverage = " partial" if sales_count < expected_count else ""
    if baseline is None or (baseline == 0 and current != 0):
        trend = "7-day avg unavailable"
    else:
        change = 0.0 if baseline == 0 else ((current - baseline) / abs(baseline)) * 100
        arrow = "▲" if change > 0 else ("▼" if change < 0 else "→")
        trend = f"{arrow}{_format_percent(abs(change))} vs 7-day avg"
    return f"K{current:,.0f}{coverage} ({trend})"


def _format_percent(value: float) -> str:
    return f"{value:.0f}%"


def _number(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _single_line(value: str) -> str:
    return " ".join(value.split())


def _required_single_line(value: str, label: str) -> str:
    cleaned = _single_line(value)
    if not cleaned:
        raise ValueError(f"{label} cannot be blank")
    return cleaned


def _optional_env(name: str) -> str | None:
    value = os.environ.get(name)
    cleaned = value.strip() if value is not None else ""
    return cleaned or None


def _required_env(name: str) -> str:
    value = _optional_env(name)
    if value is None:
        raise ValueError(f"{name} is required")
    return value


def _iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("date must use YYYY-MM-DD") from exc


if __name__ == "__main__":
    raise SystemExit(main())
