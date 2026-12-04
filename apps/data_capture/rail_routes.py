"""Rail count routes - Luvalave pilot.

A separate blueprint, so the pilot cannot disturb the reports pipeline
or the single-source cutover. Auth and CSRF come from the app's own
before_request; this module adds branch and role checks only.
"""
from __future__ import annotations

from datetime import date

from flask import (
    Blueprint,
    abort,
    current_app,
    g,
    redirect,
    render_template,
    request,
    url_for,
)

from . import rail_counts as rc
from .db import CaptureStore

bp = Blueprint("rail", __name__)

ALLOWED_ROLES = {"supervisor", "acting_supervisor", "pricing_clerk", "data_entry", "admin"}


def _store() -> CaptureStore:
    return CaptureStore(current_app.config["DATABASE"])


def _guard():
    if g.user is None:
        return redirect(url_for("login"))
    if g.user["role"] not in ALLOWED_ROLES:
        abort(403, "Rail count is not available for this role.")
    return None


def _branch() -> str:
    branch = g.user["branch"]
    if g.user["role"] == "admin":
        branch = request.args.get("branch") or "luvalave"
    if not rc.is_pilot_branch(branch):
        abort(404, "Rail count is not enabled for this branch.")
    return branch


def _page(connection, branch, rail, errors, saved,
          saved_date=None, on=None):
    today = rc.branch_today()
    on = on or today
    return render_template(
        "rail_count.html",
        branch=branch,
        branches=sorted(rc.PILOT_BRANCHES),
        rails=rc.rails(connection, branch),
        rail=rail,
        week=rc.current_week(connection),
        weeks=rc.tag_weeks(connection, limit=8),
        completeness=rc.completeness(connection, branch, on),
        today=today,
        on=on,
        latest=rc.latest_count_date(connection, branch),
        errors=errors,
        saved=saved,
        saved_date=saved_date,
    )


@bp.get("/rail-count")
def index():
    blocked = _guard()
    if blocked:
        return blocked
    branch = _branch()
    connection = _store().connect()
    try:
        return _page(
            connection, branch, None, [],
            request.args.get("saved"),
            saved_date=request.args.get("saved_on"),
            on=request.args.get("on"),
        )
    finally:
        connection.close()


@bp.route("/rail-count/<rail_code>", methods=["GET", "POST"])
def rail_form(rail_code: str):
    blocked = _guard()
    if blocked:
        return blocked
    branch = _branch()
    today = rc.branch_today()
    connection = _store().connect()
    errors: list[str] = []
    try:
        rail = next(
            (item for item in rc.rails(connection, branch)
             if item["rail_code"] == rail_code),
            None,
        )
        if rail is None:
            abort(404, "Unknown rail for this branch.")
        if request.method == "POST":
            lines = []
            for line in rail["lines"]:
                code = line["line_code"]
                if not (request.form.get("pieces_" + code) or "").strip():
                    continue
                lines.append(
                    {
                        "rail_code": rail_code,
                        "line_text": code,
                        "pieces": request.form.get("pieces_" + code),
                        "display": request.form.get("display_" + code) or 0,
                        "oldest_tag_week": request.form.get("week_" + code),
                        "oldest_qty": request.form.get("oldest_" + code) or 0,
                        "removed_oldest_qty": request.form.get("removed_" + code) or 0,
                        "note": request.form.get("note_" + code),
                    }
                )
            count_date = request.form.get("count_date") or today
            on_behalf = (request.form.get("on_behalf_of") or "").strip()
            try:
                if g.user["role"] == "data_entry" and not on_behalf:
                    failure = rc.RailCountError("Nothing was saved.")
                    failure.errors = [
                        "Posting on behalf of is required for a data entry"
                        " account: name the person who counted this rail."
                    ]
                    raise failure
                with _store().transaction() as write:
                    rc.submit(
                        write,
                        branch=branch,
                        count_date=count_date,
                        count_time=request.form.get("count_time") or None,
                        submitted_by=g.user["user_id"],
                        on_behalf_of=on_behalf or None,
                        lines=lines,
                    )
                exported = 1
                try:
                    export_con = _store().connect()
                    try:
                        rc.export_day(export_con, branch, count_date)
                    finally:
                        export_con.close()
                except Exception:
                    current_app.logger.exception(
                        "rail_count export failed: %s %s", branch, count_date)
                    exported = 0
                return redirect(
                    url_for("rail.index", branch=branch, saved=rail_code,
                            saved_on=count_date, on=count_date,
                            export=exported)
                )
            except rc.RailCountError as failure:
                errors = getattr(failure, "errors", [str(failure)])
        return _page(
            connection, branch, rail, errors, None,
            on=request.form.get("count_date"),
        )
    finally:
        connection.close()
