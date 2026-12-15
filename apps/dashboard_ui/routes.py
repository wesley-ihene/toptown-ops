"""Dashboard HTML rendering for Phase 4 operational analytics.

Wave 1 operator vs executive boundary note:
- The operator dashboard remains in TopTown Ops for operational visibility.
- Its long-term scope is upstream factual operations: what happened, what was
  recorded, and what operator-facing KPI facts are available.
- Executive intelligence and interpretive downstream framing belong in IOI
  Colony and should not expand here.
- Wave 1 makes no route or rendering behavior changes.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date
from html import escape
import json
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

from packages.common.analytics_loader import display_branch_name
from packages.common.paths import REPO_ROOT
from packages.appointments import load_register, resolve, week_for
from packages.learning_store import get_learning_artifact_path, read_latest_learning_artifact


def render_dashboard_response(
    *,
    bundle: Mapping[str, Any],
    catalog: Mapping[str, Any],
    selected_branch: str,
    selected_date: str,
    warnings: list[str],
    root: str | Path | None = None,
) -> str:
    """Render the operational dashboard page for one branch/date selection."""

    branch_daily = bundle.get("branch_daily") or {}
    staff_daily = bundle.get("staff_daily") or {}
    section_daily = bundle.get("section_daily") or {}
    branch_comparison = bundle.get("branch_comparison") or {}
    operator_action_state = bundle.get("operator_action_state") or {}
    action_summary = operator_action_state.get("summary") or {}
    pending_actions = operator_action_state.get("pending_actions") or []
    openclaw_runtime = (bundle.get("openclaw_runtime") or {}).get("openclaw") or {}
    advisory_sandbox = bundle.get("openclaw_advisory_sandbox") or {}
    advisory_status = advisory_sandbox.get("status") or {}
    advisory_sample = advisory_sandbox.get("sample") or {}
    branch_options = catalog.get("available_branches") or []
    date_options = catalog.get("available_dates") or []
    branch_query = urlencode({"branch": selected_branch, "date": selected_date})
    learning = _load_learning_bundle(selected_date)
    rail_panel = _render_rail_panel(
        bundle.get("rail_count"), selected_branch, bundle.get("rail_week"))
    release_panel = _render_release_panel(
        bundle.get("stock_release"), selected_date)
    attendance_panel = _render_attendance_panel(
        bundle.get("attendance"), selected_date)
    appointments_panel = _render_appointments_panel(selected_date, root=Path(root) if root is not None else REPO_ROOT)

    top_branch = _top_by_operational_score(branch_comparison, highest=True)
    weak_branch = _top_by_operational_score(branch_comparison, highest=False)
    operational_summary = {
        "total_branches": len(branch_options),
        "available_dates": len(date_options),
        "top_branch": top_branch["branch"] if top_branch else None,
        "weakest_branch": weak_branch["branch"] if weak_branch else None,
    }

    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>TopTown Ops Dashboard</title>
  <style>
    :root {{
      --ink: #132238;
      --muted: #56657a;
      --line: rgba(19, 34, 56, 0.12);
      --panel: rgba(255, 255, 255, 0.94);
      --accent: #005f73;
      --bg-a: #f5f3ff;
      --bg-b: #ecfeff;
      --warn-bg: #fff7ed;
      --warn-ink: #9a3412;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      color: var(--ink);
      font-family: "IBM Plex Sans", "Segoe UI", sans-serif;
      background:
        radial-gradient(circle at top left, rgba(0, 95, 115, 0.08), transparent 24%),
        linear-gradient(155deg, var(--bg-a), var(--bg-b));
    }}
    main {{ max-width: 1240px; margin: 0 auto; padding: 24px 18px 48px; }}
    header {{
      padding: 24px;
      border-radius: 24px;
      color: #fff;
      background: linear-gradient(130deg, #132238, #005f73);
      box-shadow: 0 20px 50px rgba(19, 34, 56, 0.16);
    }}
    header h1 {{ margin: 0 0 8px; font-size: 2rem; }}
    header p {{ margin: 0; color: rgba(255, 255, 255, 0.84); }}
    .toolbar, .card-grid, .section-grid {{ display: grid; gap: 16px; }}
    .toolbar {{
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      margin: 18px 0 24px;
      align-items: end;
    }}
    .panel {{
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 18px;
      padding: 18px;
      box-shadow: 0 14px 36px rgba(19, 34, 56, 0.08);
      backdrop-filter: blur(8px);
    }}
    h2 {{ margin: 0 0 14px; font-size: 1.2rem; }}
    h3 {{ margin: 0 0 10px; font-size: 1rem; }}
    label {{ display: block; margin-bottom: 8px; color: var(--muted); font-size: 0.92rem; }}
    select, button {{
      width: 100%;
      border-radius: 12px;
      border: 1px solid var(--line);
      padding: 10px 12px;
      font: inherit;
    }}
    button {{
      background: linear-gradient(135deg, #005f73, #132238);
      color: #fff;
      border: 0;
      font-weight: 700;
      cursor: pointer;
    }}
    .card-grid {{ grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); }}
    .card-label {{ color: var(--muted); font-size: 0.85rem; text-transform: uppercase; letter-spacing: 0.06em; }}
    .card-value {{ margin-top: 6px; font-size: 1.7rem; font-weight: 700; }}
    .section-grid {{ grid-template-columns: repeat(auto-fit, minmax(360px, 1fr)); margin-top: 18px; }}
    table {{ width: 100%; border-collapse: collapse; }}
    th, td {{ padding: 8px 0; border-bottom: 1px solid var(--line); text-align: left; font-size: 0.94rem; vertical-align: top; }}
    th {{ color: var(--muted); font-weight: 700; }}
    .warning {{
      margin-bottom: 18px;
      border-radius: 16px;
      padding: 14px 16px;
      background: var(--warn-bg);
      color: var(--warn-ink);
      border: 1px solid rgba(154, 52, 18, 0.14);
    }}
    .subtle {{ color: var(--muted); font-size: 0.92rem; }}
    .links a {{ color: var(--accent); text-decoration: none; font-weight: 700; }}
    .list-note {{ margin: 0; padding-left: 18px; color: var(--ink); }}
    .list-note li {{ margin: 0 0 8px; }}
    .kicker {{ color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.08em; }}
  </style>
</head>
<body>
  <main>
    <header>
      <h1>TopTown Operational Dashboard</h1>
      <p>Read-only operator interface over analytics JSON. Branch: {escape(display_branch_name(selected_branch))}. Date: {escape(selected_date)}.</p>
    </header>
    <form class="toolbar" method="get" action="/dashboard">
      <section class="panel">
        <label for="branch">Branch</label>
        <select id="branch" name="branch">{_render_branch_options(branch_options, selected_branch)}</select>
      </section>
      <section class="panel">
        <label for="date">Date</label>
        <select id="date" name="date">{_render_date_options(date_options, selected_date)}</select>
      </section>
      <section class="panel">
        <label for="apply">Filters</label>
        <button id="apply" type="submit">Apply Filters</button>
      </section>
    </form>
    {_render_warnings(warnings)}
    {rail_panel}
    {release_panel}
    {attendance_panel}
    {appointments_panel}
    <section class="panel">
      <h2>Operational Overview</h2>
      <div class="card-grid">
        {_metric_card("Total Branches Available", operational_summary["total_branches"])}
        {_metric_card("Available Dates", operational_summary["available_dates"])}
        {_metric_card("Highest Ops Score Branch", display_branch_name(operational_summary["top_branch"]) if operational_summary["top_branch"] else None)}
        {_metric_card("Lowest Ops Score Branch", display_branch_name(operational_summary["weakest_branch"]) if operational_summary["weakest_branch"] else None)}
      </div>
      <div class="section-grid">
        <article class="panel">
          <h3>Branch Comparison Table</h3>
          <table>
            <thead><tr><th>Branch</th><th>Sales</th><th>Ops Score</th><th>Conversion</th></tr></thead>
            <tbody>{_render_branch_scorecards(branch_comparison.get("branch_scorecards") or [], selected_branch)}</tbody>
          </table>
        </article>
        <article class="panel links">
          <h3>Operator API Routes</h3>
          <p><a href="/api/analytics/staff?{escape(branch_query)}">/api/analytics/staff</a></p>
          <p><a href="/api/analytics/branch_daily?{escape(branch_query)}">/api/analytics/branch_daily</a></p>
          <p><a href="/api/analytics/section?{escape(branch_query)}">/api/analytics/section</a></p>
          <p><a href="/api/analytics/branch_comparison?date={escape(selected_date)}">/api/analytics/branch_comparison</a></p>
          <p><a href="/api/actions/pending?{escape(branch_query)}">/api/actions/pending</a></p>
          <p><a href="/api/actions/summary?{escape(branch_query)}">/api/actions/summary</a></p>
          <p><a href="/api/feedback/summary?{escape(branch_query)}">/api/feedback/summary</a></p>
          <p><a href="/api/learning/summary">/api/learning/summary</a></p>
          <p><a href="/api/learning/recommendations">/api/learning/recommendations</a></p>
        </article>
        <article class="panel">
          <h3>OpenClaw Runtime</h3>
          <table>
            <tbody>
              {_summary_row("Enabled", openclaw_runtime.get("enabled"))}
              {_summary_row("Status", _openclaw_status_label(openclaw_runtime))}
              {_summary_row("Gateway URL", openclaw_runtime.get("gateway_url"))}
            </tbody>
          </table>
          <p class="subtle">Config-only adapter visibility. No gateway connectivity check is performed from the dashboard.</p>
        </article>
        <article class="panel">
          <h3>OpenClaw Advisory Sandbox</h3>
          <table>
            <tbody>
              {_summary_row("Status", _advisory_status_label(advisory_status))}
              {_summary_row("Sandbox Only", advisory_status.get("sandbox_only"))}
              {_summary_row("Mock Output", advisory_status.get("mock_output"))}
              {_summary_row("Gateway URL", advisory_status.get("gateway_url"))}
            </tbody>
          </table>
          <h3>Mock Advisory</h3>
          <table>
            <tbody>
              {_summary_row("Headline", _nested(advisory_sample, "advisory", "headline"))}
              {_summary_row("Summary", _nested(advisory_sample, "advisory", "summary"))}
              {_summary_row("Recommended Action", _nested(advisory_sample, "advisory", "recommended_action"))}
              {_summary_row("Context", advisory_sample.get("context"))}
            </tbody>
          </table>
          <p class="subtle">Sandbox-only mock advisory content. No prompts are sent, no records are written, and no automatic actions are created.</p>
        </article>
      </div>
    </section>
    <section class="panel">
      <h2>Operator Action Loop</h2>
      <div class="card-grid">
        {_metric_card("Pending Actions", action_summary.get("pending_actions"))}
        {_metric_card("Acknowledged", action_summary.get("actions_acknowledged"))}
        {_metric_card("In Progress", action_summary.get("actions_in_progress"))}
        {_metric_card("Resolved", action_summary.get("actions_resolved"))}
        {_metric_card("Dismissed", action_summary.get("actions_dismissed"))}
        {_metric_card("Stale Pending", action_summary.get("stale_pending_actions"))}
        {_metric_card("Review-Linked", action_summary.get("review_linked_actions"))}
      </div>
      <div class="section-grid">
        <article class="panel">
          <h3>Pending Actions</h3>
          <table>
            <thead><tr><th>Rule</th><th>Status</th><th>Priority</th><th>Assigned</th><th>Review</th></tr></thead>
            <tbody>{_render_pending_actions(pending_actions)}</tbody>
          </table>
        </article>
        <article class="panel">
          <h3>Feedback State</h3>
          <table>
            <tbody>
              {_summary_row("Feedback Records", action_summary.get("feedback_records"))}
              {_summary_row("Feedback Events", action_summary.get("feedback_history_events"))}
              {_summary_row("Pending Requires Ack", _count_requires_ack(pending_actions))}
              {_summary_row("Latest Date", selected_date)}
            </tbody>
          </table>
          <p class="subtle">Action files remain the source of truth for generated recommendations. Feedback is recorded separately and displayed here read-only.</p>
        </article>
      </div>
    </section>
    <section class="panel">
      <h2>Daily Learning Summary</h2>
      <p class="subtle">Concise read-only learning highlights from persisted artifacts. No analysis is triggered from the dashboard.</p>
      <div class="card-grid">
        {_metric_card("Learning Artifact Date", learning.get("artifact_date"))}
        {_metric_card("Top Review Hotspot", _top_review_hotspot_label(learning.get("review")))}
        {_metric_card("Top Recommendation", _top_recommendation_label(learning.get("recommendations")))}
        {_metric_card("Top Drift Note", _top_drift_note_label(learning.get("format_drift")))}
      </div>
      <div class="section-grid">
        <article class="panel">
          <div class="kicker">Top Issues</div>
          {_render_learning_notes(_daily_issue_notes(learning))}
        </article>
        <article class="panel">
          <div class="kicker">Top Recommendations</div>
          {_render_learning_notes(_daily_recommendation_notes(learning.get("recommendations")))}
        </article>
        <article class="panel">
          <div class="kicker">Risk Notes</div>
          {_render_learning_notes(_daily_risk_notes(learning))}
        </article>
      </div>
    </section>
    <section class="section-grid">
      <article class="panel">
        <h2>Staff Performance View</h2>
        <div class="card-grid">
          {_metric_card("Total Staff", _nested(staff_daily, "summary_counts", "total_staff_count"))}
          {_metric_card("Active Staff", _nested(staff_daily, "summary_counts", "active_staff_count"))}
          {_metric_card("Items Moved", _nested(staff_daily, "summary_counts", "total_items_moved"))}
          {_metric_card("Assisting Count", _nested(staff_daily, "summary_counts", "total_assisting_count"))}
        </div>
        <h3>Top Items Moved</h3>
        <table><thead><tr><th>Staff</th><th>Items</th><th>Section</th></tr></thead><tbody>{_render_staff_metric_rows(staff_daily.get("top_items_moved") or [], "items_moved")}</tbody></table>
        <h3>Top Assisting</h3>
        <table><thead><tr><th>Staff</th><th>Assists</th><th>Section</th></tr></thead><tbody>{_render_staff_metric_rows(staff_daily.get("top_assisting") or [], "assisting_count")}</tbody></table>
        <h3>Top Activity Score</h3>
        <table><thead><tr><th>Staff</th><th>Score</th><th>Section</th></tr></thead><tbody>{_render_staff_metric_rows(staff_daily.get("top_activity_score") or [], "activity_score")}</tbody></table>
        <h3>Lowest Productivity</h3>
        <table><thead><tr><th>Staff</th><th>Score</th><th>Duty Status</th></tr></thead><tbody>{_render_staff_low_rows(staff_daily.get("lowest_productivity") or [])}</tbody></table>
        <h3>Role Summary</h3>
        <table><thead><tr><th>Role</th><th>Staff</th><th>Avg Score</th></tr></thead><tbody>{_render_role_rows(staff_daily.get("role_summaries") or [])}</tbody></table>
        <h3>Duty Status Summary</h3>
        <table><thead><tr><th>Status</th><th>Staff</th><th>Items</th></tr></thead><tbody>{_render_duty_rows(staff_daily.get("duty_status_summaries") or [])}</tbody></table>
      </article>
      <article class="panel">
        <h2>Sales vs Staffing Efficiency View</h2>
        <div class="card-grid">
          {_metric_card("Gross Sales", branch_daily.get("gross_sales"))}
          {_metric_card("Traffic", branch_daily.get("traffic"))}
          {_metric_card("Served", branch_daily.get("served"))}
          {_metric_card("Labor Hours", branch_daily.get("labor_hours"))}
          {_metric_card("Active Staff Count", branch_daily.get("active_staff_count"))}
          {_metric_card("Sales per Active Staff", branch_daily.get("sales_per_active_staff"))}
          {_metric_card("Items per Active Staff", branch_daily.get("items_per_active_staff"))}
          {_metric_card("Assists per Active Staff", branch_daily.get("assists_per_active_staff"))}
        </div>
        <h3>Operational Flags</h3>
        <table><thead><tr><th>Code</th><th>Severity</th><th>Message</th></tr></thead><tbody>{_render_flags(branch_daily.get("operational_flags") or [])}</tbody></table>
        <p class="subtle">This view is file-backed directly from branch daily analytics. No calculations are recomputed in the dashboard.</p>
      </article>
      <article class="panel">
        <h2>Section Productivity View</h2>
        <h3>Section Table</h3>
        <table><thead><tr><th>Section</th><th>Productivity Index</th><th>Staff</th><th>Items</th></tr></thead><tbody>{_render_section_rows(section_daily.get("sections") or [])}</tbody></table>
        <h3>Unresolved Sections Indicator</h3>
        <div class="card-grid">
          {_metric_card("Unresolved Count", _nested(section_daily, "unresolved_section_tracking", "count"))}
          {_metric_card("Examples", ", ".join(_nested(section_daily, "unresolved_section_tracking", "examples") or []) or None)}
        </div>
      </article>
      <article class="panel">
        <h2>Branch Comparison Metrics</h2>
        <h3>Ranked by Sales</h3>
        <table><thead><tr><th>Rank</th><th>Branch</th><th>Sales</th></tr></thead><tbody>{_render_rank_rows(branch_comparison.get("ranked_branches_by_sales") or [], "gross_sales")}</tbody></table>
        <h3>Ranked by Conversion</h3>
        <table><thead><tr><th>Rank</th><th>Branch</th><th>Conversion</th></tr></thead><tbody>{_render_rank_rows(branch_comparison.get("ranked_branches_by_conversion") or [], "conversion_rate")}</tbody></table>
        <h3>Ranked by Staff Productivity</h3>
        <table><thead><tr><th>Rank</th><th>Branch</th><th>Productivity</th></tr></thead><tbody>{_render_rank_rows(branch_comparison.get("ranked_branches_by_staff_productivity") or [], "staff_productivity_index")}</tbody></table>
        <h3>Ranked by Operational Score</h3>
        <table><thead><tr><th>Rank</th><th>Branch</th><th>Ops Score</th></tr></thead><tbody>{_render_rank_rows(branch_comparison.get("ranked_branches_by_operational_score") or [], "operational_score")}</tbody></table>
      </article>
      <article class="panel">
        <h2>Review Hotspots</h2>
        <table><thead><tr><th>Branch</th><th>Reviews</th><th>Leading Cause</th></tr></thead><tbody>{_render_review_hotspots(learning.get("review"))}</tbody></table>
      </article>
      <article class="panel">
        <h2>Noisy Rules</h2>
        <table><thead><tr><th>Rule</th><th>Total</th><th>Dismissed</th><th>Stale</th></tr></thead><tbody>{_render_noisy_rules(learning.get("actions"))}</tbody></table>
      </article>
      <article class="panel">
        <h2>Stale Action Patterns</h2>
        <table><thead><tr><th>Rule</th><th>Branch</th><th>Status</th><th>Expiry</th></tr></thead><tbody>{_render_stale_action_patterns(learning.get("actions"))}</tbody></table>
      </article>
      <article class="panel">
        <h2>Threshold Recommendations</h2>
        <table><thead><tr><th>Target</th><th>Current</th><th>Proposed</th><th>Priority</th></tr></thead><tbody>{_render_threshold_recommendations(learning.get("recommendations"))}</tbody></table>
      </article>
      <article class="panel">
        <h2>Formatting Drift Notes</h2>
        {_render_format_drift_notes(learning.get("format_drift"))}
      </article>
    </section>
  </main>
</body>
</html>"""


def render_not_found_page(*, path: str, branch: str | None, report_date: str | None,
                          missing_product: str | None = None,
                          available_products: list[str] | None = None) -> str:
    """Render one helpful not-found page for dashboard requests."""

    filters = []
    if branch is not None:
        filters.append(f"branch={branch}")
    if report_date is not None:
        filters.append(f"date={report_date}")
    filter_text = ", ".join(filters) if filters else "no filters supplied"
    if missing_product and branch and report_date:
        detail = (
            f"<p>No dashboard for {escape(display_branch_name(branch))} on {escape(report_date)}.</p>"
            "<p><strong>Missing: branch_daily</strong> &mdash; built from the daily sales form, "
            "which was not filed for this date.</p>"
        )
        if available_products:
            detail += "<p><strong>Available for this date:</strong> " + escape(", ".join(available_products)) + ".</p>"
        else:
            detail += "<p>No analytics of any kind for this date.</p>"
    else:
        detail = "<p>No analytics outputs matched the requested route and filters.</p>"
    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Analytics Not Found</title>
  <style>
    body {{
      margin: 0;
      min-height: 100vh;
      display: grid;
      place-items: center;
      font-family: "IBM Plex Sans", "Segoe UI", sans-serif;
      background: linear-gradient(155deg, #fff7ed, #fee2e2);
      color: #7c2d12;
    }}
    article {{
      max-width: 700px;
      background: rgba(255,255,255,0.95);
      border-radius: 20px;
      padding: 28px;
      box-shadow: 0 20px 48px rgba(124, 45, 18, 0.12);
    }}
    a {{ color: #9a3412; font-weight: 700; }}
  </style>
</head>
<body>
  <article>
    <h1>Analytics Not Found</h1>
    {detail}
    <p><strong>Route:</strong> {escape(path)}</p>
    <p><strong>Filters:</strong> {escape(filter_text)}</p>
    <p><a href="/dashboard">Back to dashboard</a></p>
  </article>
</body>
</html>"""


def render_partial_dashboard_response(
    *,
    branch: str,
    report_date: str,
    catalog: Mapping[str, Any],
    rail_count: Mapping[str, Any] | None,
    stock_release: Mapping[str, Any] | None,
    attendance: Mapping[str, Any] | None,
    rail_week: Mapping[str, Any] | None = None,
) -> str:
    """Show dated source observations without daily trading summaries."""
    branches = _render_branch_options(catalog.get("available_branches") or [], branch)
    dates = list(catalog.get("available_dates") or [])
    if report_date not in dates:
        dates.insert(0, report_date)
    date_options = _render_date_options(dates, report_date)

    def row(*values: Any) -> str:
        return "<tr>" + "".join(f"<td>{escape(str(value)) if value is not None else '—'}</td>" for value in values) + "</tr>"

    def panel(title: str, headers: tuple[str, ...], rows: list[str], filed: bool,
              extra: str = "") -> str:
        if not filed:
            body = "<p>not filed for this date</p>"
        elif rows:
            head = "".join(f"<th>{escape(value)}</th>" for value in headers)
            body = f"<table><thead><tr>{head}</tr></thead><tbody>{''.join(rows)}</tbody></table>"
        else:
            body = "<p>Filed for this date; no entries recorded.</p>"
        return f'<section class="panel"><h2>{escape(title)}</h2>{body}{extra}</section>'

    rail_lines = (rail_count or {}).get("lines") or []
    rail_rows = [
        row(item.get("rail_code"), item.get("line"), item.get("pieces"),
            item.get("oldest_qty"), item.get("note"))
        for item in rail_lines
    ]
    if rail_lines:
        total_pieces = sum(item.get("pieces") or 0 for item in rail_lines)
        total_oldest = sum(item.get("oldest_qty") or 0 for item in rail_lines)
        oldest_share = f"{total_oldest / total_pieces:.1%}" if total_pieces else "—"
        rail_rows.append(row("Total", "All lines", f"{total_pieces:,}",
                             f"{total_oldest:,}", f"{oldest_share} of pieces"))
    rail_panel = panel("Daily Rail & Stock Count",
                       ("Rail", "Line", "Pieces observed", "Oldest quantity observed", "Note"),
                       rail_rows, rail_count is not None,
                       _render_oldest_tag_view(rail_week) if rail_count is not None else "")

    release_day = (stock_release or {}).get("day")
    release_rows = [
        row(item.get("bale_id"), item.get("item_name"), item.get("qty"))
        for item in (release_day or {}).get("items") or []
    ]
    release_panel = panel("Bales Released — Bale Control",
                          ("Bale", "Item", "Pieces released"), release_rows,
                          release_day is not None)

    attendance_rows = [
        row(item.get("staff_name"), item.get("status") or item.get("raw_status"))
        for item in (attendance or {}).get("items") or []
    ]
    attendance_panel = panel("Attendance", ("Staff", "Status"), attendance_rows,
                             attendance is not None)

    return f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Incomplete day — TopTown Ops Dashboard</title>
  <style>
    body {{ margin: 0; font-family: "IBM Plex Sans", "Segoe UI", sans-serif; color: #132238; background: #f5f3ff; }}
    main {{ max-width: 1240px; margin: 0 auto; padding: 24px 18px 48px; }}
    .banner {{ background: #7c2d12; color: white; padding: 20px; border-radius: 16px; }}
    .banner h1 {{ margin: 0 0 8px; }}
    .banner p {{ margin: 6px 0; }}
    .toolbar, .panels {{ display: grid; gap: 16px; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); margin: 18px 0; }}
    .panel {{ background: white; border: 1px solid #d8dde5; border-radius: 16px; padding: 18px; overflow-x: auto; }}
    .filter {{ background: white; border: 1px solid #d8dde5; border-radius: 16px; padding: 18px; }}
    label {{ display: block; margin-bottom: 6px; }}
    select, button {{ width: 100%; padding: 10px; font: inherit; }}
    table {{ width: 100%; border-collapse: collapse; }}
    th, td {{ text-align: left; padding: 8px; border-bottom: 1px solid #d8dde5; vertical-align: top; }}
    .suppressed {{ font-weight: 700; }}
  </style>
</head>
<body><main>
  <div class="banner" role="alert">
    <h1>Incomplete day — branch_daily not built: no sales form filed for {escape(report_date)}.</h1>
  </div>
  <form class="toolbar" method="get" action="/dashboard">
    <section class="filter"><label for="branch">Branch</label><select id="branch" name="branch">{branches}</select></section>
    <section class="filter"><label for="date">Date</label><select id="date" name="date">{date_options}</select></section>
    <section class="filter"><label for="apply">Filters</label><button id="apply" type="submit">Apply Filters</button></section>
  </form>
  <div class="panels">{rail_panel}{release_panel}{attendance_panel}</div>
  <p class="suppressed">Other dashboard panels: requires branch_daily, which is not built for this date.</p>
</main></body></html>"""


def _metric_card(label: str, value: Any) -> str:
    rendered = "n/a" if value is None else escape(str(value))
    return f'<section class="panel"><div class="card-label">{escape(label)}</div><div class="card-value">{rendered}</div></section>'


def _nested(payload: Mapping[str, Any], key: str, child: str) -> Any:
    block = payload.get(key)
    if isinstance(block, Mapping):
        return block.get(child)
    return None


def _render_branch_options(options: list[dict[str, Any]], selected_branch: str) -> str:
    return "".join(
        f'<option value="{escape(str(option["slug"]))}"{" selected" if option["slug"] == selected_branch else ""}>{escape(str(option["display_name"]))}</option>'
        for option in options
    )


def _render_date_options(options: list[str], selected_date: str) -> str:
    return "".join(
        f'<option value="{escape(option)}"{" selected" if option == selected_date else ""}>{escape(option)}</option>'
        for option in options
    )


def _render_warnings(warnings: list[str]) -> str:
    if not warnings:
        return ""
    return '<section class="warning">' + "".join(f"<p>{escape(warning)}</p>" for warning in warnings) + "</section>"


def _render_pending_actions(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return '<tr><td colspan="5">No pending operator actions.</td></tr>'
    rendered: list[str] = []
    for row in rows[:8]:
        review_label = "linked" if row.get("linked_review_queue_path") else "none"
        rendered.append(
            "<tr>"
            f"<td>{escape(str(row.get('rule_code') or row.get('action_type') or 'unknown'))}</td>"
            f"<td>{escape(str(row.get('effective_status') or 'pending'))}</td>"
            f"<td>{escape(str(row.get('priority') or 'n/a'))}</td>"
            f"<td>{escape(str(row.get('assigned_to') or 'unassigned'))}</td>"
            f"<td>{escape(review_label)}</td>"
            "</tr>"
        )
    return "".join(rendered)


def _load_learning_bundle(report_date: str) -> dict[str, Any]:
    review = _read_learning_artifact_for_date_or_latest("review_summary", report_date)
    actions = _read_learning_artifact_for_date_or_latest("action_effectiveness", report_date)
    recommendations = _read_learning_artifact_for_date_or_latest("threshold_recommendations", report_date)
    format_drift = _read_learning_artifact_for_date_or_latest("format_drift", report_date)
    artifact_dates = [
        _artifact_date(payload)
        for payload in (review, actions, recommendations, format_drift)
        if isinstance(payload, Mapping)
    ]
    return {
        "artifact_date": max(artifact_dates) if artifact_dates else None,
        "review": review,
        "actions": actions,
        "recommendations": recommendations,
        "format_drift": format_drift,
    }


def _read_learning_artifact_for_date_or_latest(category: str, report_date: str) -> dict[str, Any] | None:
    try:
        dated_path = get_learning_artifact_path(category, report_date)
    except ValueError:
        return None
    payload = _read_json_path(dated_path)
    if payload is not None:
        return payload
    return read_latest_learning_artifact(category)


def _read_json_path(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _artifact_date(payload: Mapping[str, Any]) -> str | None:
    value = payload.get("date")
    if isinstance(value, str) and value.strip():
        return value.strip()
    value = payload.get("report_date")
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _top_review_hotspot_label(payload: Any) -> str | None:
    if not isinstance(payload, Mapping):
        return None
    hotspots = payload.get("branch_review_heatmap")
    if not isinstance(hotspots, list) or not hotspots:
        return None
    top = hotspots[0]
    if not isinstance(top, Mapping):
        return None
    return f"{top.get('branch') or 'unknown'} ({top.get('total_reviews') or 0})"


def _top_recommendation_label(payload: Any) -> str | None:
    if not isinstance(payload, Mapping):
        return None
    rows = payload.get("recommendations")
    if not isinstance(rows, list) or not rows:
        return None
    first = rows[0]
    if not isinstance(first, Mapping):
        return None
    return str(first.get("recommendation_id") or first.get("target_area") or "n/a")


def _top_drift_note_label(payload: Any) -> str | None:
    if not isinstance(payload, Mapping):
        return None
    rows = payload.get("frequent_format_issues")
    if not isinstance(rows, list) or not rows:
        return None
    first = rows[0]
    if not isinstance(first, Mapping):
        return None
    return str(first.get("issue_code") or "n/a")


def _daily_issue_notes(learning: Mapping[str, Any]) -> list[str]:
    notes: list[str] = []
    review = learning.get("review")
    if isinstance(review, Mapping):
        hotspots = review.get("branch_review_heatmap")
        if isinstance(hotspots, list) and hotspots:
            top = hotspots[0]
            if isinstance(top, Mapping):
                notes.append(
                    f"Review hotspot: {top.get('branch') or 'unknown'} with {top.get('total_reviews') or 0} review items."
                )
    actions = learning.get("actions")
    if isinstance(actions, Mapping):
        noisy = actions.get("noisy_rules_candidates")
        if isinstance(noisy, list) and noisy:
            top = noisy[0]
            if isinstance(top, Mapping):
                notes.append(
                    f"Noisy rule candidate: {top.get('rule_code') or 'unknown'} with {top.get('total_actions') or 0} actions."
                )
    format_drift = learning.get("format_drift")
    if isinstance(format_drift, Mapping):
        issues = format_drift.get("frequent_format_issues")
        if isinstance(issues, list) and issues:
            top = issues[0]
            if isinstance(top, Mapping):
                notes.append(
                    f"Formatting drift: {top.get('issue_code') or 'unknown'} seen across {top.get('count') or 0} records."
                )
    return notes[:3]


def _daily_recommendation_notes(payload: Any) -> list[str]:
    if not isinstance(payload, Mapping):
        return []
    rows = payload.get("recommendations")
    if not isinstance(rows, list) or not rows:
        return []
    notes: list[str] = []
    for row in rows[:3]:
        if not isinstance(row, Mapping):
            continue
        notes.append(
            f"{row.get('priority') or 'n/a'} priority: {row.get('target_area') or 'unknown'} to {row.get('proposed_threshold') or 'n/a'}."
        )
    return notes


def _daily_risk_notes(learning: Mapping[str, Any]) -> list[str]:
    notes: list[str] = []
    actions = learning.get("actions")
    if isinstance(actions, Mapping):
        stale = actions.get("stale_actions_summary")
        if isinstance(stale, Mapping) and stale.get("count"):
            notes.append(f"Stale action risk: {stale.get('count')} pending actions are past expiry.")
    recommendations = learning.get("recommendations")
    if isinstance(recommendations, Mapping) and recommendations.get("recommendation_count"):
        notes.append(
            f"Threshold review required: {recommendations.get('recommendation_count')} human-approved recommendations are pending."
        )
    review = learning.get("review")
    if isinstance(review, Mapping):
        outcomes = review.get("review_outcomes")
        if isinstance(outcomes, Mapping) and outcomes.get("still_pending"):
            notes.append(f"Review backlog: {outcomes.get('still_pending')} items still pending manual resolution.")
    return notes[:3]


def _render_learning_notes(notes: list[str]) -> str:
    if not notes:
        return '<p class="subtle">No learning highlights available yet.</p>'
    return '<ul class="list-note">' + "".join(f"<li>{escape(note)}</li>" for note in notes) + "</ul>"


def _render_review_hotspots(payload: Any) -> str:
    if not isinstance(payload, Mapping):
        return '<tr><td colspan="3">No review learning artifact available yet.</td></tr>'
    rows = payload.get("branch_review_heatmap")
    if not isinstance(rows, list) or not rows:
        return '<tr><td colspan="3">No review hotspots detected.</td></tr>'
    rendered: list[str] = []
    for row in rows[:5]:
        if not isinstance(row, Mapping):
            continue
        reasons = row.get("by_reason")
        leading_reason = "n/a"
        if isinstance(reasons, list) and reasons and isinstance(reasons[0], Mapping):
            leading_reason = str(reasons[0].get("reason") or "n/a")
        rendered.append(
            f"<tr><td>{escape(str(row.get('branch') or 'unknown'))}</td><td>{escape(str(row.get('total_reviews') or 0))}</td><td>{escape(leading_reason)}</td></tr>"
        )
    return "".join(rendered) or '<tr><td colspan="3">No review hotspots detected.</td></tr>'


def _render_noisy_rules(payload: Any) -> str:
    if not isinstance(payload, Mapping):
        return '<tr><td colspan="4">No action learning artifact available yet.</td></tr>'
    rows = payload.get("noisy_rules_candidates")
    if not isinstance(rows, list) or not rows:
        return '<tr><td colspan="4">No noisy rules flagged.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('rule_code') or 'unknown'))}</td><td>{escape(str(row.get('total_actions') or 0))}</td><td>{escape(str(row.get('dismissed_rate') or 0))}</td><td>{escape(str(row.get('stale_pending_rate') or 0))}</td></tr>"
        for row in rows[:5]
        if isinstance(row, Mapping)
    )


def _render_stale_action_patterns(payload: Any) -> str:
    if not isinstance(payload, Mapping):
        return '<tr><td colspan="4">No action learning artifact available yet.</td></tr>'
    summary = payload.get("stale_actions_summary")
    if not isinstance(summary, Mapping):
        return '<tr><td colspan="4">No stale action patterns available.</td></tr>'
    rows = summary.get("items")
    if not isinstance(rows, list) or not rows:
        return '<tr><td colspan="4">No stale action patterns detected.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('rule_code') or 'unknown'))}</td><td>{escape(str(row.get('branch') or 'unknown'))}</td><td>{escape(str(row.get('effective_status') or 'pending'))}</td><td>{escape(str(row.get('expires_at') or 'n/a'))}</td></tr>"
        for row in rows[:5]
        if isinstance(row, Mapping)
    )


def _render_threshold_recommendations(payload: Any) -> str:
    if not isinstance(payload, Mapping):
        return '<tr><td colspan="4">No threshold recommendation artifact available yet.</td></tr>'
    rows = payload.get("recommendations")
    if not isinstance(rows, list) or not rows:
        return '<tr><td colspan="4">No threshold recommendations pending.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('target_area') or 'unknown'))}</td><td>{escape(str(row.get('current_threshold') or 'n/a'))}</td><td>{escape(str(row.get('proposed_threshold') or 'n/a'))}</td><td>{escape(str(row.get('priority') or 'n/a'))}</td></tr>"
        for row in rows[:5]
        if isinstance(row, Mapping)
    )


def _render_format_drift_notes(payload: Any) -> str:
    if not isinstance(payload, Mapping):
        return '<p class="subtle">No format drift artifact available yet.</p>'
    issues = payload.get("frequent_format_issues")
    notes = payload.get("branch_training_notes")
    output: list[str] = []
    if isinstance(issues, list) and issues:
        output.append("<h3>Frequent Issues</h3><table><thead><tr><th>Issue</th><th>Count</th><th>Branches</th></tr></thead><tbody>")
        for row in issues[:4]:
            if not isinstance(row, Mapping):
                continue
            output.append(
                f"<tr><td>{escape(str(row.get('issue_code') or 'unknown'))}</td><td>{escape(str(row.get('count') or 0))}</td><td>{escape(', '.join(str(item) for item in (row.get('branches') or [])) or 'n/a')}</td></tr>"
            )
        output.append("</tbody></table>")
    else:
        output.append('<p class="subtle">No recurring formatting drift detected.</p>')
    if isinstance(notes, list) and notes:
        output.append("<h3>Branch Notes</h3>")
        output.append(
            '<ul class="list-note">'
            + "".join(
                f"<li><strong>{escape(str(row.get('branch') or 'unknown'))}:</strong> {escape(str(row.get('note') or 'No note'))}</li>"
                for row in notes[:3]
                if isinstance(row, Mapping)
            )
            + "</ul>"
        )
    return "".join(output)


def _summary_row(label: str, value: Any) -> str:
    rendered = "n/a" if value is None else escape(str(value))
    return f"<tr><th>{escape(label)}</th><td>{rendered}</td></tr>"


def _openclaw_status_label(payload: Mapping[str, Any]) -> str | None:
    enabled = payload.get("enabled")
    if enabled is True:
        return "Configured"
    if enabled is False:
        return "Standby"
    status = payload.get("status")
    if isinstance(status, str) and status.strip():
        return status.strip()
    return None


def _advisory_status_label(payload: Mapping[str, Any]) -> str | None:
    status = payload.get("status")
    if isinstance(status, str) and status.strip():
        return status.strip().replace("_", " ").title()
    return None


def _count_requires_ack(rows: list[dict[str, Any]]) -> int:
    return sum(1 for row in rows if row.get("requires_ack") is True)


def _render_staff_metric_rows(rows: list[dict[str, Any]], metric: str) -> str:
    if not rows:
        return '<tr><td colspan="3">No staff analytics available.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('staff_name') or 'Unknown'))}</td><td>{escape(str(row.get(metric)))}</td><td>{escape(str(row.get('section') or 'unresolved'))}</td></tr>"
        for row in rows[:5]
    )


def _render_staff_low_rows(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return '<tr><td colspan="3">No productivity data available.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('staff_name') or 'Unknown'))}</td><td>{escape(str(row.get('activity_score')))}</td><td>{escape(str(row.get('duty_status') or 'unknown'))}</td></tr>"
        for row in rows[:5]
    )


def _render_role_rows(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return '<tr><td colspan="3">No role summary available.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('role') or 'unassigned'))}</td><td>{escape(str(row.get('staff_count')))}</td><td>{escape(str(row.get('avg_activity_score')))}</td></tr>"
        for row in rows
    )


def _render_duty_rows(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return '<tr><td colspan="3">No duty summary available.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('duty_status') or 'unknown'))}</td><td>{escape(str(row.get('staff_count')))}</td><td>{escape(str(row.get('total_items_moved')))}</td></tr>"
        for row in rows
    )


def _render_flags(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return '<tr><td colspan="3">No operational flags.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('code')))}</td><td>{escape(str(row.get('severity')))}</td><td>{escape(str(row.get('message')))}</td></tr>"
        for row in rows
    )


def _render_section_rows(rows: list[dict[str, Any]]) -> str:
    if not rows:
        return '<tr><td colspan="4">No section analytics available.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('section') or 'unknown'))}</td><td>{escape(str(row.get('productivity_index')))}</td><td>{escape(str(row.get('staff_count')))}</td><td>{escape(str(row.get('items_moved')))}</td></tr>"
        for row in rows[:12]
    )


def _render_rank_rows(rows: list[dict[str, Any]], metric: str) -> str:
    if not rows:
        return '<tr><td colspan="3">No ranking available.</td></tr>'
    return "".join(
        f"<tr><td>{escape(str(row.get('rank')))}</td><td>{escape(display_branch_name(str(row.get('branch') or 'unknown')))}</td><td>{escape(str(row.get(metric)))}</td></tr>"
        for row in rows
    )


def _render_branch_scorecards(rows: list[dict[str, Any]], selected_branch: str) -> str:
    if not rows:
        return '<tr><td colspan="4">No branch comparison available.</td></tr>'
    rendered = []
    for row in rows:
        branch = str(row.get("branch") or "unknown")
        label = display_branch_name(branch)
        if branch == selected_branch:
            label = f"{label} *"
        rendered.append(
            f"<tr><td>{escape(label)}</td><td>{escape(str(row.get('gross_sales')))}</td><td>{escape(str(row.get('operational_score')))}</td><td>{escape(str(row.get('conversion_rate')))}</td></tr>"
        )
    return "".join(rendered)


def _top_by_operational_score(comparison: Mapping[str, Any], *, highest: bool) -> Mapping[str, Any] | None:
    rows = comparison.get("branch_scorecards")
    if not isinstance(rows, list):
        return None
    candidates = [row for row in rows if isinstance(row, Mapping) and row.get("operational_score") is not None]
    if not candidates:
        return None
    ordered = sorted(
        candidates,
        key=lambda row: (
            float(row["operational_score"]),
            str(row.get("branch") or ""),
        ),
        reverse=highest,
    )
    return ordered[0]


def _render_appointments_panel(report_date: str, *, root: Path = REPO_ROOT) -> str:
    register = load_register(root)
    _, friday = week_for(report_date)
    branches = ("bena_road", "lae_5th_street", "lae_malaita", "luvalave", "waigani")
    posts = [post for post in register.get("posts", []) if post.get("prints_on_board")]
    lines = []
    expiring = []
    unnamed = []
    for branch in branches:
        cells = []
        for post_row in posts:
            post = post_row["post"]
            state = resolve(register, branch, post, report_date)
            label = state["label"]
            cells.append(f"<td>{escape(label)} <small>({escape(state['state'])})</small></td>")
            if state["state"] == "unnamed":
                unnamed.append(f"{display_branch_name(branch)}: {post.replace('_', ' ')}")
            row = state.get("appointment")
            if state["state"] == "confirmed" and row and row["end_date"] == friday:
                expiring.append(f"{display_branch_name(branch)}: {post.replace('_', ' ')} — {row['holder_name']}")
        lines.append(f"<tr><th>{escape(display_branch_name(branch))}</th>{''.join(cells)}</tr>")
    covers = []
    for row in register.get("appointments", []):
        if row["basis"] == "cover" and row["start_date"] <= report_date <= row["end_date"]:
            days = (date.fromisoformat(row["end_date"]) - date.fromisoformat(report_date)).days + 1
            covers.append(f"{display_branch_name(row['branch'])}: {row['holder_name']} to {row['end_date']} ({days} day(s) remaining)")
    def items(values: list[str]) -> str:
        return "<ul>" + "".join(f"<li>{escape(value)}</li>" for value in values) + "</ul>" if values else "<p>None.</p>"
    missing = "<p><strong>Appointment export missing. Confirm and export appointments in Capture.</strong></p>" if register.get("missing") else ""
    return (
        f'<section class="panel"><h2>Appointments · week ending {escape(friday)}</h2>{missing}'
        '<p>Weekly confirmations by branch. Appointments never gate filing.</p>'
        '<table><thead><tr><th>Branch</th>'
        + ''.join(f"<th>{escape(str(post['label']))}</th>" for post in posts)
        + '</tr></thead><tbody>'
        + "".join(lines) + "</tbody></table>"
        + "<h3>Expiring Friday</h3>" + items(expiring)
        + "<h3>Unnamed posts</h3>" + items(unnamed)
        + "<h3>Open cover</h3>" + items(covers)
        + "<p>Pricing clerk assessment: not assessable — Bale Control records the approver, not the preparer.</p></section>"
    )


def _render_rail_panel(payload: Mapping[str, Any] | None, branch: str,
                       week: Mapping[str, Any] | None = None) -> str:
    """Daily Rail & Stock Count: completeness, oldest tags, then exceptions.

    Empty string when the branch has no rail-count artefact, so branches
    outside the pilot show nothing rather than an empty box.
    """
    if not payload:
        return ""
    comp = payload.get("completeness") or {}
    lines = payload.get("lines") or []
    exceptions = list(payload.get("exceptions") or [])
    exceptions.extend((week or {}).get("exceptions") or [])
    posting = payload.get("posting") or {}

    head = "<p><strong>{} of {} lines posted.</strong> Rails posted: {}.</p>".format(
        comp.get("lines_filed", 0), comp.get("lines_expected", 0),
        escape(", ".join(comp.get("rails_filed") or [])) or "none",
    )
    if comp.get("rails_missing"):
        head += "<p><strong>Not posted yet:</strong> {}</p>".format(
            escape(", ".join(comp["rails_missing"])))
        head += ("<p>Not posted means not yet entered on this site. A rail"
                 " may have reported by WhatsApp and be waiting on data"
                 " entry.</p>")
    if comp.get("lines_filed_on_retired"):
        head += ("<p><strong>{} line(s) filed against retired register"
                 " lines</strong> &mdash; these need re-filing against"
                 " the current register: {}</p>").format(
            len(comp["lines_filed_on_retired"]),
            escape(", ".join(
                "%s %s" % (item.get("rail_code") or "",
                           item.get("line_code") or "")
                for item in comp["lines_filed_on_retired"])))
    if comp.get("unresolved"):
        head += "<p><strong>Line names needing a decision:</strong> {}</p>".format(
            escape("; ".join(
                "%s %s" % (u.get("rail_code") or "", u.get("line_text_raw") or "")
                for u in comp["unresolved"])))
    if posting.get("max_lag_days"):
        head += ("<p>Posting lag: up to {} day(s) between the rail being"
                 " counted and the count being entered; {} line(s) entered"
                 " after the day they were counted.</p>").format(
            posting.get("max_lag_days"), posting.get("lines_posted_late"))
    if comp.get("on_behalf"):
        head += "<p>Filed on behalf of: {}</p>".format(
            escape(", ".join(str(o.get("on_behalf_of") or "")
                             for o in comp["on_behalf"])))

    if exceptions:
        rows = "".join(
            "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
                escape(str(e.get("kind") or "").replace("_", " ")),
                escape(str(e.get("rail_code") or "")),
                escape(str(e.get("line") or "")),
                escape(_rail_exception_detail(e)),
            )
            for e in exceptions
        )
        body = ("<table><thead><tr><th>Exception</th><th>Rail</th><th>Line</th>"
                "<th>Detail</th></tr></thead><tbody>" + rows + "</tbody></table>")
    else:
        body = "<p>No exceptions recorded for this day.</p>"

    noted = [item for item in lines if item.get("note")]
    notes = ""
    if noted:
        notes = "<h3>Notes, exactly as written</h3><ul>" + "".join(
            "<li><strong>{} {}</strong> &mdash; {}</li>".format(
                escape(str(item.get("rail_code") or "")),
                escape(str(item.get("line") or "")),
                escape(str(item.get("note") or "")),
            )
            for item in noted
        ) + "</ul>"

    return (
        '<section class="panel"><h2>Daily Rail &amp; Stock Count</h2>'
        + head + _render_oldest_tag_view(week)
        + '<details><summary>Exceptions ({})</summary>'.format(len(exceptions))
        + body + '</details>' + notes
        + "<p>Pieces and oldest quantities are observed counts. Movement is"
          " inferred and is not a sales figure &mdash; a sale is confirmed at"
          " the till only.</p></section>"
    )


def _render_oldest_tag_view(week: Mapping[str, Any] | None) -> str:
    """Render registered lines and rail totals from Best Seller Points data."""
    if not week:
        return "<p>Weekly oldest-tag data is unavailable.</p>"
    if week.get("error"):
        return "<p>{}</p>".format(escape(str(week["error"])))

    def number(value: Any) -> str:
        return "&ndash;" if value is None else escape(str(value))

    def percent(numerator: Any, denominator: Any) -> str:
        return ("{}%".format(round(numerator * 100 / denominator))
                if numerator is not None and denominator else "&ndash;")

    rails = sorted(week.get("rails") or [], key=lambda rail: rail["rail_code"])
    lines = sorted(
        ((rail, line) for rail in rails for line in rail["line_details"]),
        key=lambda pair: (-(pair[1].get("oldest_now") or 0),
                          pair[0]["rail_code"], pair[1]["line_code"]),
    )
    review = ("Review colour: <strong>{}</strong> (tag week {}). ".format(
        escape(str(week["review_colour"])), escape(str(week["review_week_start"])))
        if week.get("review_week_start") else
        "No review colour is set for this week; sold figures are unavailable. ")
    introduction = ("<h3>Oldest tags</h3><p>{}Counts through {}. "
                    "Line quantities use each active register line's latest count "
                    "from the preceding Friday through the selected date. "
                    "Oldest now = latest count minus change tags entered from the count date.</p>").format(
        review, escape(str(week["window_end"])))
    line_rows = "".join(
        "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}{}{}"
        "</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
            escape(str(rail["rail_code"])),
            escape(str(line["line_label"])),
            escape(str(rail.get("owner_name") or "Unassigned")),
            number(line["pieces"]),
            (" <small>({})</small>".format(escape(str(line["count_date"])))
             if line["count_date"] else ""),
            " <strong>rail full</strong>" if line["full"] else "",
            ("{}: not reported (owner reported {})".format(
                escape(str(week["review_colour"])),
                escape(str(line["reported_colour"])))
             if line.get("reported_colour") else
             escape(str(line["oldest_colour"] or "Unknown"))
             if line["count_date"] else "&ndash;"),
            ("not available" if line.get("reported_colour") else number(line.get("oldest_now"))),
            percent(line.get("oldest_now"), line["pieces"]),
            number(line["start_qty"]),
            (escape(str(line["status"])) if line.get("status") else "&ndash;"),
        ) for rail, line in lines
    ) or '<tr><td colspan="9">No registered lines for this branch.</td></tr>'
    total_rows = "".join(
        "<tr><th>{}</th><td>{}</td><td>{}</td><td>{}</td><td>{}</td>"
        "<td>{}</td></tr>".format(
            escape(str(rail["rail_code"])),
            escape(str(rail.get("owner_name") or "Unassigned")),
            number(rail["pieces"] if rail["load_date"] else None),
            number(sum(line.get("oldest_now") or 0 for line in rail["line_details"])
                   if rail["load_date"] and not any(
                       line.get("reported_colour") for line in rail["line_details"])
                   else None),
            number(rail["start_qty"] if rail["lines"] else None),
            (lambda st: "Oldest increased" if "Oldest increased" in st else "Not moving" if "Not moving" in st else "Not counted" if "Not counted" in st else "Moving" if "Moving" in st else "Cleared" if st else "&ndash;")([l.get("status") for l in rail["line_details"] if l.get("status")]),
        ) for rail in rails
    ) or '<tr><td colspan="6">No rail totals available.</td></tr>'
    return (
        introduction
        + '<div style="overflow-x:auto"><table style="min-width:1200px"><thead><tr><th>Rail</th><th>Line</th>'
          '<th>Owner</th><th>Total pieces</th><th>Oldest colour</th>'
          '<th>Oldest now</th><th>Oldest % of line</th><th>Oldest at week start</th><th>Status</th>'
          ''
          '</tr></thead><tbody>' + line_rows + '</tbody></table></div>'
        + '<h3>Rail totals</h3><div style="overflow-x:auto"><table><thead><tr>'
          '<th>Rail</th><th>Owner</th><th>Total pieces</th><th>Oldest now</th>'
          '<th>Oldest at week start</th><th>Status</th>'
          '</tr></thead><tbody>'
        + total_rows + '</tbody></table></div>'
    )


def _rail_exception_detail(exception: Mapping[str, Any]) -> str:
    """One short phrase of numbers for a rail-count exception."""
    if exception.get("kind") == "wrong_oldest_colour":
        return "{}: not reported (owner reported {})".format(
            exception.get("review_colour"), exception.get("reported_colour"))
    if exception.get("increase") is not None:
        return "+%s since %s (%s to %s)" % (
            exception.get("increase"), exception.get("since"),
            exception.get("from"), exception.get("to"),
        )
    bits = []
    if exception.get("oldest_qty") is not None:
        bits.append("%s of %s pieces on the oldest tag" % (
            exception.get("oldest_qty"), exception.get("pieces")))
    elif exception.get("pieces") is not None:
        bits.append("%s pieces, all on the oldest tag" % exception.get("pieces"))
    if exception.get("weeks_old") is not None:
        bits.append("%s weeks old" % exception.get("weeks_old"))
    return ", ".join(bits)


def _render_release_panel(payload: Mapping[str, Any] | None, report_date: str) -> str:
    """Bales released: the selected day, then the trailing window."""
    from html import escape

    if not payload:
        return ""
    day = payload.get("day")
    totals = payload.get("totals") or {}
    window = payload.get("window") or []
    days = payload.get("days") or len(window)

    table = ""
    if day:
        metrics = day.get("metrics") or {}
        head = (
            "<p><strong>{} bale(s) released &middot; {} pieces &middot; K{}"
            "</strong><br>Cost K{} &middot; GP K{} ({}%) &middot; {} kg</p>"
        ).format(
            escape(str(metrics.get("bales_released") or 0)),
            escape(str(metrics.get("total_qty") or 0)),
            escape(str(metrics.get("total_amount") or "0.00")),
            escape(str(metrics.get("total_cost") or "0.00")),
            escape(str(metrics.get("gp_amount") or "0.00")),
            escape(str(metrics.get("gp_pct") or "0")),
            escape(str(metrics.get("total_weight_kg") or "0")),
        )
        if metrics.get("damaged_quantity"):
            head += "<p>Damaged: {} piece(s), coverage {}</p>".format(
                escape(str(metrics.get("damaged_quantity"))),
                escape(str(metrics.get("damaged_quantity_coverage") or "")),
            )
        items = day.get("items") or []
        if items:
            rows = "".join(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td>"
                "<td>{}</td><td>{}</td></tr>".format(
                    escape(str(item.get("bale_id") or "")),
                    escape(str(item.get("item_name") or "")),
                    escape(str(item.get("qty") or 0)),
                    escape(str(item.get("amount") or "")),
                    escape(str(item.get("price_per_piece") or "")),
                    escape(str(item.get("gp_pct") or "")),
                )
                for item in items
            )
            table = (
                "<table><thead><tr><th>Bale</th><th>Item</th><th>Pieces</th>"
                "<th>Amount K</th><th>K/piece</th><th>GP %</th></tr></thead>"
                "<tbody>" + rows + "</tbody></table>"
            )
    else:
        head = (
            "<p><strong>No bales released on {}.</strong> An absent record is"
            " a release of zero, not missing data &mdash; the exporter cannot"
            " write a zero file.</p>"
        ).format(escape(str(report_date)))

    wrows = "".join(
        "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>".format(
            escape(str(entry.get("date") or "")),
            escape(str(entry.get("bales") or 0)),
            escape(str(entry.get("qty") or 0)),
            ("%.2f" % entry.get("amount", 0.0)) if entry.get("released") else "no release",
        )
        for entry in window
    )
    summary = (
        "<p><strong>Last {} days:</strong> {} bales &middot; {} pieces"
        " &middot; K{:.2f} &middot; cost K{:.2f} &middot; GP K{:.2f}<br>"
        "Released on {} of {} days; no release on {}.</p>"
    ).format(
        days, totals.get("bales", 0), totals.get("qty", 0),
        totals.get("amount", 0.0), totals.get("cost", 0.0), totals.get("gp", 0.0),
        totals.get("days_released", 0), days, totals.get("days_zero", 0),
    )

    return (
        '<section class="panel"><h2>Bales Released &mdash; Bale Control</h2>'
        + head + table + summary
        + "<table><thead><tr><th>Date</th><th>Bales</th><th>Pieces</th>"
          "<th>Amount K</th></tr></thead><tbody>" + wrows + "</tbody></table>"
        + "<p>Released value, cost and GP come from Bale Control at the moment"
          " of release. A day with no record is a release of zero. No"
          " release-to-sales ratio is shown here &mdash; that metric is"
          " specified separately and is not yet approved.</p></section>"
    )


_ATTENDANCE_LABELS = (
    ("on_time_present_count", "On time"),
    ("late_count", "Late"),
    ("off_count", "Off (rostered)"),
    ("absent_with_notice_count", "Absent, with notice"),
    ("absent_without_notice_count", "Absent, without notice"),
    ("sick_count", "Sick"),
    ("annual_leave_count", "Annual leave"),
    ("on_suspension_count", "On suspension"),
    ("legacy_absent_count", "Absent (legacy coding)"),
)


def _render_attendance_panel(payload: Mapping[str, Any] | None, report_date: str) -> str:
    """Attendance from Capture. Labelled 'staff present', never 'active staff'."""
    from html import escape

    if not payload:
        return (
            '<section class="panel"><h2>Attendance</h2>'
            "<p><strong>No attendance record filed for {}.</strong></p>"
            "</section>"
        ).format(escape(str(report_date)))

    metrics = payload.get("metrics") or {}
    items = payload.get("items") or []

    head = (
        "<p><strong>{} on the roster &middot; {} present (includes late)"
        " &middot; {} off</strong></p>"
    ).format(
        escape(str(metrics.get("total_staff_records") or 0)),
        escape(str(metrics.get("present_count") or 0)),
        escape(str(metrics.get("off_count") or 0)),
    )

    rows = "".join(
        "<tr><td>{}</td><td>{}</td></tr>".format(escape(label), escape(str(metrics.get(key))))
        for key, label in _ATTENDANCE_LABELS
        if metrics.get(key)
    )
    breakdown = ""
    if rows:
        breakdown = ("<table><thead><tr><th>Status</th><th>Staff</th></tr>"
                     "</thead><tbody>" + rows + "</tbody></table>")

    people = ""
    if items:
        people = "<h3>By person</h3><table><thead><tr><th>Staff</th>"
        people += "<th>Status</th></tr></thead><tbody>" + "".join(
            "<tr><td>{}</td><td>{}</td></tr>".format(
                escape(str(item.get("staff_name") or "")),
                escape(str(item.get("status") or item.get("raw_status") or "")),
            )
            for item in items
        ) + "</tbody></table>"

    return (
        '<section class="panel"><h2>Attendance &mdash; TopTown Capture</h2>'
        + head + breakdown + people
        + "<p><strong>Staff present</strong> counts present plus late, as"
          " recorded on the attendance form. It is <strong>not</strong> the"
          " same figure as &ldquo;Active Staff Count&rdquo; further down this"
          " page, which comes from the retired HR performance form and counts"
          " on-duty statuses. The two can legitimately differ.</p></section>"
    )
