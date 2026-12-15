"""Read-only operator portal and deprecated executive compatibility server.

Wave 2 keeps operator routes active in TopTown Ops while isolating deprecated
CEO/executive surfaces behind compatibility routing only.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from apps.ceo_api.routes import route_request as ceo_route_request
from apps.ceo_api.vital_few import ROUTE as VITAL_FEW_API_ROUTE
from apps.ceo_api.vital_few import route_request as vital_few_route_request
from apps.ceo_dashboard_ui.routes import render_ceo_dashboard_response
from apps.ceo_dashboard_ui.vital_few import render_vital_few_dashboard
from apps.dashboard_api.routes import route_request as dashboard_route_request
from apps.taop_ops_api.routes import route_request as taop_ops_route_request
from apps.dashboard_ui.routes import render_dashboard_response, render_not_found_page, render_partial_dashboard_response
from analytics.phase5_executive import (
    build_ceo_dashboard,
)
from analytics.ceo_vital_few import build_phase1_dashboard
from packages.feedback_store import build_action_feedback_state
from packages.openclaw_adapter import generate_advisory, get_advisory_status, get_runtime_status
from packages.common.analytics_loader import (
    build_catalog,
    canonical_branch_or_none,
    load_branch_analytics,
    load_branch_comparison,
)

SERVICE_NAME = "phase4_dashboard_api"
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 8010
HEALTH_ROUTE = "/health"
OPERATOR_DASHBOARD_ROUTES = {"/", "/dashboard"}
DEPRECATED_EXECUTIVE_DASHBOARD_ROUTES = {"/ceo", "/ceo/dashboard"}
DEPRECATED_EXECUTIVE_API_PREFIXES = ("/api/ceo", "/api/executive")
VITAL_FEW_DASHBOARD_ROUTE = "/ceo/vital-few"
COMPATIBILITY_QUERY_PARAM = "compat"
RUNTIME_STATUS = "LIVE_RUNTIME"
RUNTIME_OWNER = "phase4_portal"
RUNTIME_NOTE = (
    "Live read-only dashboard/API router. Deprecated executive surfaces remain "
    "compatibility-only behind this portal."
)


@dataclass(slots=True)
class PortalHttpResponse:
    """Simple response envelope for testable request dispatch."""

    status_code: int
    body: bytes
    content_type: str = "application/json; charset=utf-8"


def dispatch_http_request(
    *,
    method: str,
    target: str,
    root: str | Path | None = None,
) -> PortalHttpResponse:
    """Dispatch one read-only dashboard or API request."""

    parsed = urlparse(target)
    path = parsed.path or "/"
    params = parse_qs(parsed.query, keep_blank_values=True)
    compatibility_mode = _compatibility_mode_requested(params) or _compatibility_mode_requested_from_query(parsed.query)

    if method != "GET":
        return _json_response(
            HTTPStatus.METHOD_NOT_ALLOWED,
            {
                "ok": False,
                "service": SERVICE_NAME,
                "error": "method_not_allowed",
                "message": "Phase 4 portal is read-only and supports GET only.",
            },
        )

    if path == HEALTH_ROUTE:
        catalog = build_catalog(root=root)
        return _json_response(
            HTTPStatus.OK,
            {
                "ok": True,
                "service": SERVICE_NAME,
                "analytics_root": catalog["analytics_root"],
            },
        )

    result = vital_few_route_request(path, params, root=str(root) if root is not None else None)
    if result is not None:
        status_code, payload = result
        return _json_response(status_code, payload)

    if _is_hidden_deprecated_surface(path) and not compatibility_mode:
        return _deprecated_surface_hidden_response(path=path)

    result = dashboard_route_request(path, params, root=str(root) if root is not None else None)
    if result is not None:
        status_code, payload = result
        return _json_response(status_code, payload)

    result = taop_ops_route_request(path, params, root=str(root) if root is not None else None)
    if result is not None:
        status_code, payload = result
        return _json_response(status_code, payload)

    result = ceo_route_request(path, params, root=str(root) if root is not None else None)
    if result is not None:
        status_code, payload = result
        return _json_response(status_code, payload)

    if path == "/api/dashboard":
        return _dashboard_json_response(params=params, root=root)
    if path == "/api/ceo/dashboard":
        return _ceo_dashboard_json_response(params=params, root=root)
    if path in OPERATOR_DASHBOARD_ROUTES:
        return _dashboard_response(path=path, params=params, root=root)
    if path == VITAL_FEW_DASHBOARD_ROUTE:
        return _vital_few_dashboard_response(params=params, root=root)
    if path in DEPRECATED_EXECUTIVE_DASHBOARD_ROUTES:
        return _ceo_dashboard_response(path=path, params=params, root=root)

    if path.startswith("/api/"):
        return _json_response(
            HTTPStatus.NOT_FOUND,
            {
                "ok": False,
                "service": SERVICE_NAME,
                "error": "route_not_found",
                "message": f"Unsupported API route: {path}",
            },
        )
    return _html_response(HTTPStatus.NOT_FOUND, render_not_found_page(path=path, branch=None, report_date=None))


def serve(*, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT, root: str | Path | None = None) -> ThreadingHTTPServer:
    """Create one live HTTP server for the Phase 4 portal."""

    class Phase4PortalHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            response = dispatch_http_request(method="GET", target=self.path, root=root)
            self.send_response(response.status_code)
            self.send_header("Content-Type", response.content_type)
            self.send_header("Content-Length", str(len(response.body)))
            self.end_headers()
            self.wfile.write(response.body)

        def log_message(self, format: str, *args: object) -> None:
            return

    return ThreadingHTTPServer((host, port), Phase4PortalHandler)


def _dashboard_json_response(
    *,
    params: Mapping[str, list[str]],
    root: str | Path | None = None,
) -> PortalHttpResponse:
    selection = _resolve_selection(params=params, root=root)
    if selection is None:
        return _json_response(
            HTTPStatus.NOT_FOUND,
            {
                "ok": False,
                "service": SERVICE_NAME,
                "error": "analytics_not_found",
                "message": "No analytics output matched the requested filters.",
                "branch": canonical_branch_or_none(_query_value(params, "branch")),
                "report_date": _query_value(params, "date"),
            },
        )

    bundle = _load_bundle(branch=selection["branch"], report_date=selection["report_date"], root=root)
    if not any(bundle[key] is not None for key in ("staff", "branch_daily", "section", "branch_comparison")):
        return _json_response(
            HTTPStatus.NOT_FOUND,
            {
                "ok": False,
                "service": SERVICE_NAME,
                "error": "analytics_not_found",
                "message": "No analytics output matched the requested filters.",
                "branch": selection["branch"],
                "report_date": selection["report_date"],
            },
        )
    return _json_response(
        HTTPStatus.OK,
        {
            "ok": True,
            "service": SERVICE_NAME,
            "filters": selection,
            "catalog": build_catalog(root=root, branch=selection["branch"]),
            "datasets": bundle,
        },
    )


def _dashboard_response(
    *,
    path: str,
    params: Mapping[str, list[str]],
    root: str | Path | None = None,
) -> PortalHttpResponse:
    selection = _resolve_selection(params=params, root=root)
    if selection is None:
        return _html_response(
            HTTPStatus.NOT_FOUND,
            render_not_found_page(
                path=path,
                branch=canonical_branch_or_none(_query_value(params, "branch")),
                report_date=_query_value(params, "date"),
            ),
        )

    available = _available_daily_products(**selection, root=root)
    if "branch_daily" not in available:
        independent = {"rail_count", "pricing_stock_release", "attendance"}
        if independent.intersection(available):
            rail_count = _load_rail_count(**selection, root=root)
            html = render_partial_dashboard_response(
                branch=selection["branch"],
                report_date=selection["report_date"],
                catalog=build_catalog(root=root, branch=selection["branch"]),
                rail_count=rail_count,
                stock_release=_load_stock_release(**selection, root=root),
                attendance=_load_attendance(**selection, root=root),
                rail_week=_load_rail_week(**selection, root=root) if rail_count else None,
            )
            return _html_response(HTTPStatus.OK, html)
        return _html_response(
            HTTPStatus.NOT_FOUND,
            render_not_found_page(
                path=path,
                branch=selection["branch"],
                report_date=selection["report_date"],
                missing_product="branch_daily",
                available_products=available,
            ),
        )

    bundle = _load_bundle(branch=selection["branch"], report_date=selection["report_date"], root=root)
    if not any(bundle[key] is not None for key in ("staff", "branch_daily", "section", "branch_comparison")):
        available = _available_daily_products(**selection, root=root)
        return _html_response(
            HTTPStatus.NOT_FOUND,
            render_not_found_page(
                path=path,
                branch=selection["branch"],
                report_date=selection["report_date"],
                missing_product="branch_daily",
                available_products=available,
            ),
        )

    warnings = []
    for key, label in (
        ("staff", "Staff Performance"),
        ("branch_daily", "Sales vs Staffing Efficiency"),
        ("section", "Section Productivity"),
        ("branch_comparison", "Branch Comparison"),
    ):
        if bundle.get(key) is None:
            warnings.append(f"{label} analytics are missing for the current selection.")

    if bundle.get("rail_count"):
        bundle["rail_week"] = _load_rail_week(
            branch=selection["branch"], report_date=selection["report_date"], root=root,
        )
    html = render_dashboard_response(
        bundle=bundle,
        catalog=build_catalog(root=root, branch=selection["branch"]),
        selected_branch=selection["branch"],
        selected_date=selection["report_date"],
        warnings=warnings,
        root=root,
    )
    return _html_response(HTTPStatus.OK, html)


def _ceo_dashboard_json_response(
    *,
    params: Mapping[str, list[str]],
    root: str | Path | None = None,
) -> PortalHttpResponse:
    selection = _resolve_selection(params=params, root=root)
    if selection is None:
        return _json_response(
            HTTPStatus.NOT_FOUND,
            {
                "ok": False,
                "service": SERVICE_NAME,
                "error": "analytics_not_found",
                "message": "No analytics output matched the requested filters.",
                "branch": canonical_branch_or_none(_query_value(params, "branch")),
                "report_date": _query_value(params, "date"),
            },
        )

    dashboard, error = build_ceo_dashboard(selection["branch"], selection["report_date"], root=str(root) if root is not None else None)
    if dashboard is None:
        return _json_response(HTTPStatus.NOT_FOUND, {"ok": False, "service": SERVICE_NAME, **(error or {})})
    return _json_response(
        HTTPStatus.OK,
        {
            "ok": True,
            "service": SERVICE_NAME,
            "filters": selection,
            "dashboard": dashboard,
        },
    )


def _ceo_dashboard_response(
    *,
    path: str,
    params: Mapping[str, list[str]],
    root: str | Path | None = None,
) -> PortalHttpResponse:
    selection = _resolve_selection(params=params, root=root)
    if selection is None:
        return _html_response(
            HTTPStatus.NOT_FOUND,
            render_not_found_page(
                path=path,
                branch=canonical_branch_or_none(_query_value(params, "branch")),
                report_date=_query_value(params, "date"),
            ),
        )

    dashboard, error = build_ceo_dashboard(selection["branch"], selection["report_date"], root=str(root) if root is not None else None)
    if dashboard is None:
        return _html_response(
            HTTPStatus.NOT_FOUND,
            render_not_found_page(path=path, branch=selection["branch"], report_date=selection["report_date"]),
        )
    catalog = build_catalog(root=root, branch=selection["branch"])
    html = render_ceo_dashboard_response(
        dashboard=dashboard,
        selected_branch=selection["branch"],
        selected_date=selection["report_date"],
        available_branches=catalog["available_branches"],
        available_dates=catalog["available_dates"],
    )
    return _html_response(HTTPStatus.OK, html)


def _vital_few_dashboard_response(
    *,
    params: Mapping[str, list[str]],
    root: str | Path | None = None,
) -> PortalHttpResponse:
    catalog = build_catalog(root=root)
    report_date = _query_value(params, "date")
    if report_date is None:
        dates = catalog["available_comparison_dates"] or catalog["available_dates"]
        report_date = dates[0] if dates else None
    if report_date is None:
        return _html_response(
            HTTPStatus.NOT_FOUND,
            render_not_found_page(path=VITAL_FEW_DASHBOARD_ROUTE, branch=None, report_date=None),
        )
    try:
        dashboard = build_phase1_dashboard(
            report_date,
            branch=_query_value(params, "branch"),
            root=root,
        )
    except ValueError:
        return _html_response(
            HTTPStatus.BAD_REQUEST,
            render_not_found_page(
                path=VITAL_FEW_DASHBOARD_ROUTE,
                branch=_query_value(params, "branch"),
                report_date=report_date,
            ),
        )
    dates = list(dict.fromkeys([*catalog["available_comparison_dates"], *catalog["available_dates"]]))
    html = render_vital_few_dashboard(
        dashboard=dashboard,
        available_dates=dates,
        show_all=(_query_value(params, "show") or "").lower() == "all",
    )
    return _html_response(HTTPStatus.OK, html)


def _resolve_selection(
    *,
    params: Mapping[str, list[str]],
    root: str | Path | None = None,
) -> dict[str, str] | None:
    branch = canonical_branch_or_none(_query_value(params, "branch"))
    report_date = _query_value(params, "date")
    catalog = build_catalog(root=root, branch=branch)

    if branch is None:
        branches = catalog["available_branches"]
        branch = str(branches[0]["slug"]) if branches else None
    if branch is None:
        return None

    dates = catalog["available_dates"] if catalog["selected_branch"] == branch else build_catalog(root=root, branch=branch)["available_dates"]
    if report_date is None:
        report_date = dates[0] if dates else (catalog["available_comparison_dates"][0] if catalog["available_comparison_dates"] else None)
    if report_date is None:
        return None

    return {"branch": branch, "report_date": report_date}


def _available_daily_products(
    *,
    branch: str,
    report_date: str,
    root: str | Path | None = None,
) -> list[str]:
    """Report dated source files without loading analytics or opening Capture."""
    from packages.common.paths import REPO_ROOT

    base = Path(root) if root is not None else REPO_ROOT
    sources = (
        ("branch_daily", base / "analytics" / "branch_daily" / branch),
        ("staff_daily", base / "analytics" / "staff_daily" / branch),
        ("section_daily", base / "analytics" / "section_daily" / branch),
        ("rail_count", base / "analytics" / "rail_count" / branch),
        ("pricing_stock_release", base / "records" / "structured_taop_preview" / "pricing_stock_release" / branch),
        ("attendance", base / "records" / "structured" / "hr_attendance" / branch),
    )
    return [product for product, folder in sources if (folder / f"{report_date}.json").is_file()]


def _load_rail_count(
    *,
    branch: str,
    report_date: str,
    root: str | Path | None = None,
) -> dict[str, Any] | None:
    """Read one day's rail-count artefact, or None when absent.

    Deliberately NOT registered in BRANCH_ANALYTICS_PRODUCTS: that dict
    also drives the available-date catalogue, so a date holding only a
    rail file would become selectable and then fail this module's own
    not-found guard.
    """
    import json
    from pathlib import Path as _Path

    from packages.common.paths import REPO_ROOT

    base = _Path(root) if root is not None else _Path(REPO_ROOT)
    path = base / "analytics" / "rail_count" / branch / f"{report_date}.json"
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _load_rail_week(*, branch: str, report_date: str,
                    root: str | Path | None = None) -> dict[str, Any]:
    """Compute weekly rail movement from Capture, capped at the selected day."""
    import os
    import sqlite3
    from contextlib import closing

    from apps.data_capture import rail_counts, rail_points
    from packages.common.paths import REPO_ROOT

    base = Path(root) if root is not None else Path(REPO_ROOT)
    path = (base / "data" / "capture.sqlite3" if root is not None else
            Path(os.environ.get("TOPTOWN_CAPTURE_DB", str(base / "data" / "capture.sqlite3"))))
    if not path.is_file():
        return {"error": "Weekly oldest-tag data is unavailable: Capture database is missing."}
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as connection:
            connection.row_factory = sqlite3.Row
            week = rail_counts.current_week(connection, on=report_date)
            if week is None:
                return {"error": "Weekly oldest-tag data is unavailable: no tag week covers this date."}
            return rail_points.compute_week(
                connection, branch, week["week_start"], today=report_date,
            )
    except sqlite3.Error:
        return {"error": "Weekly oldest-tag data is unavailable from Capture."}


def _load_attendance(
    *,
    branch: str,
    report_date: str,
    root: str | Path | None = None,
) -> dict[str, Any] | None:
    """Attendance for one day, from the structured record.

    Attendance is NOT the retired HR performance form. `present_count`
    is written as present + late (domain.py:318) and is a different
    definition from phase3's `active_staff_count`, which counts on-duty
    statuses in HR performance. The panel labels it "staff present" for
    that reason, per the 8 November audit.
    """
    import json
    from pathlib import Path as _Path

    from packages.common.paths import REPO_ROOT

    base = _Path(root) if root is not None else _Path(REPO_ROOT)
    path = (base / "records" / "structured" / "hr_attendance" / branch
            / ("%s.json" % report_date))
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _load_stock_release(
    *,
    branch: str,
    report_date: str,
    root: str | Path | None = None,
    days: int = 7,
) -> dict[str, Any] | None:
    """Bale releases for one day, plus a trailing window.

    An absent file is a release of ZERO, not missing data: the exporter
    cannot write a zero file, confirmed by Management 7 November. The
    window therefore counts days with a release separately from days
    with none, so a week of three and a week of seven never print the
    same.
    """
    import json
    from datetime import date as _date, timedelta
    from pathlib import Path as _Path

    from packages.common.paths import REPO_ROOT

    base = _Path(root) if root is not None else _Path(REPO_ROOT)
    folder = (base / "records" / "structured_taop_preview"
              / "pricing_stock_release" / branch)
    if not folder.exists():
        return None

    def _read(day: str) -> dict[str, Any] | None:
        try:
            return json.loads((folder / ("%s.json" % day)).read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    try:
        end = _date.fromisoformat(report_date)
    except ValueError:
        return None

    window: list[dict[str, Any]] = []
    totals = {"bales": 0, "qty": 0, "amount": 0.0, "cost": 0.0,
              "gp": 0.0, "days_released": 0, "days_zero": 0}
    for offset in range(days - 1, -1, -1):
        day = (end - timedelta(days=offset)).isoformat()
        payload = _read(day)
        metrics = (payload or {}).get("metrics") or {}
        entry = {
            "date": day,
            "released": payload is not None,
            "bales": int(metrics.get("bales_released") or 0),
            "qty": int(metrics.get("total_qty") or 0),
            "amount": float(metrics.get("total_amount") or 0),
        }
        window.append(entry)
        totals["bales"] += entry["bales"]
        totals["qty"] += entry["qty"]
        totals["amount"] += entry["amount"]
        totals["cost"] += float(metrics.get("total_cost") or 0)
        totals["gp"] += float(metrics.get("gp_amount") or 0)
        if payload is None:
            totals["days_zero"] += 1
        else:
            totals["days_released"] += 1

    return {"day": _read(report_date), "window": window,
            "totals": totals, "days": days}


def _load_bundle(
    *,
    branch: str,
    report_date: str,
    root: str | Path | None = None,
) -> dict[str, Any]:
    staff_payload, _ = load_branch_analytics("staff", branch=branch, report_date=report_date, root=root)
    branch_daily_payload, _ = load_branch_analytics("branch_daily", branch=branch, report_date=report_date, root=root)
    section_payload, _ = load_branch_analytics("section", branch=branch, report_date=report_date, root=root)
    comparison_payload, _ = load_branch_comparison(report_date=report_date, root=root)
    rail_payload = _load_rail_count(branch=branch, report_date=report_date, root=root)
    release_payload = _load_stock_release(
        branch=branch, report_date=report_date, root=root)
    attendance_payload = _load_attendance(
        branch=branch, report_date=report_date, root=root)
    return {
        "branch": branch,
        "report_date": report_date,
        "staff": staff_payload,
        "staff_daily": staff_payload,
        "branch_daily": branch_daily_payload,
        "section": section_payload,
        "section_daily": section_payload,
        "branch_comparison": comparison_payload,
        "rail_count": rail_payload,
        "stock_release": release_payload,
        "attendance": attendance_payload,
        "operator_action_state": build_action_feedback_state(
            report_date,
            branch=branch,
            output_root=root,
        ),
        "openclaw_runtime": get_runtime_status(),
        "openclaw_advisory_sandbox": {
            "status": get_advisory_status(),
            "sample": generate_advisory(
                "Branch Advisory Sandbox",
                {
                    "branch": branch,
                    "report_date": report_date,
                },
            ),
        },
    }


def _query_value(params: Mapping[str, list[str]], key: str) -> str | None:
    values = params.get(key)
    if not values:
        return None
    value = values[0].strip()
    return value or None


def _compatibility_mode_requested(params: Mapping[str, list[str]]) -> bool:
    requested = _query_value(params, COMPATIBILITY_QUERY_PARAM)
    if requested is None:
        return False
    return requested.lower() in {"1", "true", "yes", "on"}


def _compatibility_mode_requested_from_query(query: str) -> bool:
    for token in query.split("&"):
        key, _, value = token.partition("=")
        if key != COMPATIBILITY_QUERY_PARAM:
            continue
        if value.lower() in {"1", "true", "yes", "on"}:
            return True
    return False


def _is_hidden_deprecated_surface(path: str) -> bool:
    if path in {VITAL_FEW_DASHBOARD_ROUTE, VITAL_FEW_API_ROUTE}:
        return False
    if path in DEPRECATED_EXECUTIVE_DASHBOARD_ROUTES:
        return True
    if path.startswith(DEPRECATED_EXECUTIVE_API_PREFIXES):
        return True
    return False


def _deprecated_surface_hidden_response(*, path: str) -> PortalHttpResponse:
    payload = {
        "ok": False,
        "service": SERVICE_NAME,
        "error": "deprecated_surface_hidden",
        "message": (
            "Deprecated CEO/executive surfaces are hidden from normal TopTown Ops "
            f"exposure. Add `{COMPATIBILITY_QUERY_PARAM}=1` only for rollback or "
            "automation compatibility."
        ),
        "path": path,
        "compatibility_query": f"{COMPATIBILITY_QUERY_PARAM}=1",
        "operator_routes": ["/dashboard", "/api/analytics/*", "/api/dashboard"],
    }
    if path.startswith("/api/"):
        return _json_response(HTTPStatus.NOT_FOUND, payload)
    return _html_response(
        HTTPStatus.NOT_FOUND,
        f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Deprecated Surface Hidden</title>
  <style>
    body {{
      margin: 0;
      min-height: 100vh;
      display: grid;
      place-items: center;
      font-family: "IBM Plex Sans", "Segoe UI", sans-serif;
      background: linear-gradient(155deg, #eff6ff, #f8fafc);
      color: #0f172a;
    }}
    article {{
      max-width: 720px;
      background: rgba(255, 255, 255, 0.96);
      border-radius: 20px;
      padding: 28px;
      box-shadow: 0 20px 48px rgba(15, 23, 42, 0.12);
      border: 1px solid rgba(15, 23, 42, 0.08);
    }}
    code {{ font-family: "IBM Plex Mono", monospace; }}
    a {{ color: #0f766e; font-weight: 700; }}
  </style>
</head>
<body>
  <article>
    <h1>Deprecated Surface Hidden</h1>
    <p>CEO/executive compatibility routes are no longer part of normal TopTown Ops product exposure.</p>
    <p><strong>Route:</strong> {path}</p>
    <p>Use <code>{COMPATIBILITY_QUERY_PARAM}=1</code> only for rollback or automation compatibility.</p>
    <p><a href="/dashboard">Back to dashboard</a></p>
  </article>
</body>
</html>""",
    )


def _json_response(status_code: int, payload: Mapping[str, Any]) -> PortalHttpResponse:
    return PortalHttpResponse(
        status_code=status_code,
        body=json.dumps(dict(payload), indent=2, sort_keys=True).encode("utf-8"),
    )


def _html_response(status_code: int, body: str) -> PortalHttpResponse:
    return PortalHttpResponse(
        status_code=status_code,
        body=body.encode("utf-8"),
        content_type="text/html; charset=utf-8",
    )
