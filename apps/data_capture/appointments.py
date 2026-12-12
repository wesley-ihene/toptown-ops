"""Management appointment register. Appointments never gate report submission."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import logging
import sqlite3
from uuid import uuid4

from flask import Blueprint, abort, current_app, g, redirect, render_template, request, url_for

from packages.appointments import export_register, resolve, week_for
from .db import CaptureStore
from .rail_counts import branch_today

bp = Blueprint("appointments", __name__)
LOGGER = logging.getLogger(__name__)
REPORT_TYPES = ("sales_income", "supervisor_control", "hr_performance", "hr_attendance")
PNG_TIMEZONE = timezone(timedelta(hours=10))


def _date(value: str) -> str:
    return date.fromisoformat(value).isoformat()


def _admin():
    if g.user is None:
        return redirect(url_for("login_page"))
    if g.user["role"] != "admin":
        abort(403)
    return None


def _insert(connection, *, branch: str, post: str, holder_name: str, basis: str,
            start_date: str, end_date: str, actor: str, note: str = "", staff_id: str | None = None):
    start_date, end_date = _date(start_date), _date(end_date)
    if end_date < start_date:
        raise ValueError("End date must be on or after start date.")
    if not holder_name.strip() or not actor.strip():
        raise ValueError("Holder and appointing manager are required.")
    if not connection.execute("SELECT 1 FROM appointment_post WHERE post=? AND active=1", (post,)).fetchone():
        raise ValueError("Unknown or inactive post.")
    if staff_id:
        staff = connection.execute("SELECT full_name,branch FROM staff WHERE staff_id=?", (staff_id,)).fetchone()
        if not staff or staff["branch"] != branch or staff["full_name"] != holder_name.strip():
            raise ValueError("Staff record does not match the named holder and branch.")
    else:
        staff = connection.execute(
            "SELECT staff_id FROM staff WHERE branch=? AND full_name=? COLLATE NOCASE",
            (branch, holder_name.strip())).fetchone()
        staff_id = staff["staff_id"] if staff else None
    connection.execute(
        "INSERT INTO appointment (appointment_id,branch,post,staff_id,holder_name,basis,start_date,end_date,appointed_by,decision_note)"
        " VALUES (?,?,?,?,?,?,?,?,?,?)",
        (str(uuid4()), branch, post, staff_id or None, holder_name.strip(), basis,
         start_date, end_date, actor, note.strip() or None),
    )


def _assessment(connection, row: dict, today: str, root: str) -> dict:
    """Branch evidence for a supervisor term, never an automated verdict."""
    end = min(row["end_date"], today)
    if end < row["start_date"]:
        return {"due": 0, "filed": 0, "same_day": 0, "sales": "Term has not begun", "rail": "Not due"}
    days = (date.fromisoformat(end) - date.fromisoformat(row["start_date"])).days + 1
    reports = connection.execute(
        "SELECT report_type,report_date,MIN(submitted_at) AS submitted_at FROM reports WHERE branch=?"
        " AND report_date BETWEEN ? AND ? AND report_type IN (?,?,?,?)"
        " GROUP BY report_type,report_date",
        (row["branch"], row["start_date"], end, *REPORT_TYPES)).fetchall()
    same_day = 0
    for report in reports:
        try:
            submitted = datetime.fromisoformat(report["submitted_at"].replace("Z", "+00:00"))
            if submitted.tzinfo is None:
                submitted = submitted.replace(tzinfo=timezone.utc)
            same_day += submitted.astimezone(PNG_TIMEZONE).date().isoformat() == report["report_date"]
        except ValueError:
            pass
    sales = "Only full Saturday–Friday terms use the board's weekly target"
    if row["start_date"] == week_for(row["end_date"])[0] and row["end_date"] <= today:
        try:
            from analytics.ceo_vital_few import build_phase1_dashboard
            board = build_phase1_dashboard(row["end_date"], branch=row["branch"], root=root)
            scope = board["branches"][0]
            signal = scope["role_signals"][0]
            percentage = signal.get("percentage_of_target")
            sales = f"{percentage:.1%} of target" if isinstance(percentage, (float, int)) else "Board sales unavailable"
        except (ValueError, OSError, KeyError, IndexError):
            LOGGER.exception("Could not load board sales for appointment %s", row["appointment_id"])
            sales = "Board sales unavailable; check analytics source"
    try:
        lines = connection.execute(
            "SELECT COUNT(*) FROM rail_register WHERE branch=? AND active=1", (row["branch"],)).fetchone()[0]
        if row["end_date"] < today:
            rail = "Historical rail register not versioned; completeness unavailable"
        elif lines:
            filed = connection.execute(
                "SELECT COUNT(*) FROM (SELECT DISTINCT count_date,rail_code,line_code FROM rail_count"
                " WHERE branch=? AND count_date BETWEEN ? AND ? AND line_code IS NOT NULL)",
                (row["branch"], row["start_date"], end)).fetchone()[0]
            rail = f"{filed}/{lines * days} line-days (current rail register)"
        else:
            rail = "Not live at this branch"
    except sqlite3.OperationalError:
        rail = "Rail register unavailable"
    return {"due": days * len(REPORT_TYPES), "filed": len(reports),
            "same_day": same_day, "sales": sales, "rail": rail}


def _rail_filer_evidence(connection, row: dict, today: str) -> str:
    end = min(row["end_date"], today)
    if end < row["start_date"]:
        return "Term has not begun"
    accounts = connection.execute(
        "SELECT user_id FROM users WHERE branch=? AND full_name=? COLLATE NOCASE",
        (row["branch"], row["holder_name"])).fetchall()
    if len(accounts) != 1:
        return "Account not uniquely resolved; no personal count shown"
    try:
        count = connection.execute(
            "SELECT COUNT(*) FROM rail_count WHERE branch=? AND submitted_by=?"
            " AND count_date BETWEEN ? AND ? AND version=1",
            (row["branch"], accounts[0]["user_id"], row["start_date"], end)).fetchone()[0]
    except sqlite3.OperationalError:
        return "Rail count data unavailable"
    return f"{count} original rail-count row(s) submitted by this account"


@bp.route("/admin/appointments", methods=["GET", "POST"])
def index():
    blocked = _admin()
    if blocked:
        return blocked
    store: CaptureStore = current_app.extensions["capture_store"]
    masters = current_app.extensions["capture_masters"]
    branches = masters.branches()
    with store.connect() as connection:
        weekly_posts = [dict(row) for row in connection.execute(
            "SELECT post,label,assessable FROM appointment_post WHERE active=1 AND prints_on_board=1 ORDER BY post")]
    today = branch_today()
    week_start, week_end = week_for(today)
    if date.fromisoformat(today).weekday() == 4:
        week_start, week_end = week_for((date.fromisoformat(today) + timedelta(days=1)).isoformat())
    error = None
    exported = None
    if request.method == "POST":
        try:
            action = request.form.get("action", "")
            branch = request.form.get("branch", "")
            if branch not in branches:
                raise ValueError("Unknown branch.")
            with store.transaction() as connection:
                if action == "appoint":
                    _insert(connection, branch=branch, post=request.form.get("post", ""),
                            holder_name=request.form.get("holder_name", ""),
                            basis=request.form.get("basis", ""),
                            start_date=request.form.get("start_date", ""),
                            end_date=request.form.get("end_date", ""),
                            actor=g.user["full_name"], note=request.form.get("decision_note", ""),
                            staff_id=request.form.get("staff_id") or None)
                elif action == "close":
                    appointment_id = request.form.get("appointment_id", "")
                    row = connection.execute("SELECT * FROM appointment WHERE appointment_id=? AND branch=?",
                                             (appointment_id, branch)).fetchone()
                    if not row:
                        raise ValueError("Appointment not found.")
                    closed_on = _date(request.form.get("closed_early_on", ""))
                    reason = request.form.get("closed_reason", "").strip()
                    if not reason or closed_on < row["start_date"] or closed_on >= row["end_date"]:
                        raise ValueError("Give a reason and a close date inside the term, before its end.")
                    connection.execute(
                        "UPDATE appointment SET end_date=?, closed_early_on=?, closed_reason=? WHERE appointment_id=?",
                        (closed_on, closed_on, reason, appointment_id))
                elif action == "confirm_week":
                    start = _date(request.form.get("week_start", ""))
                    if date.fromisoformat(start).weekday() != 5:
                        raise ValueError("Weekly terms must start on Saturday.")
                    end = (date.fromisoformat(start) + timedelta(days=6)).isoformat()
                    for post_row in weekly_posts:
                        post = post_row["post"]
                        name = request.form.get(f"{post}_name", "").strip()
                        basis = request.form.get(f"{post}_basis", "substantive")
                        if not name:
                            raise ValueError(f"{post.replace('_', ' ').title()} needs a name.")
                        existing = connection.execute(
                            "SELECT holder_name,basis FROM appointment WHERE branch=? AND post=?"
                            " AND basis IN ('substantive','acting') AND start_date<=? AND end_date>=?",
                            (branch, post, start, end)).fetchone()
                        if existing:
                            if existing["holder_name"] != name or existing["basis"] != basis:
                                raise ValueError(f"{post} already has a confirmed term; close it before changing.")
                            continue
                        _insert(connection, branch=branch, post=post, holder_name=name,
                                basis=basis, start_date=start, end_date=end,
                                actor=g.user["full_name"], note="Weekly management confirmation")
                else:
                    raise ValueError("Unknown appointment action.")
            with store.connect() as connection:
                exported = export_register(connection, current_app.config["REPO_ROOT"], on_date=today)
            if exported:
                return redirect(url_for("appointments.index", saved="1"))
            error = "Appointment saved, but export failed (exported = 0). Board and dashboard are stale; retry export."
        except (ValueError, sqlite3.IntegrityError) as exc:
            error = str(exc)
    with store.connect() as connection:
        posts = [dict(row) for row in connection.execute(
            "SELECT * FROM appointment_post WHERE active=1 ORDER BY post")]
        rows = [dict(row) for row in connection.execute(
            "SELECT * FROM appointment ORDER BY start_date DESC,branch,post")]
        register = {"appointments": rows}
        current = {(branch, post_row["post"]): resolve(register, branch, post_row["post"], week_start)
                   for branch in branches for post_row in weekly_posts}
        assessable = {post["post"] for post in posts if post["assessable"]}
    return render_template("appointments.html", branches=branches, posts=posts,
                           rows=rows, current=current, week_start=week_start,
                           week_end=week_end, today=today, error=error,
                           saved=request.args.get("saved") == "1", exported=exported,
                           assessable=assessable,
                           weekly_posts=weekly_posts)


@bp.get("/admin/appointments/<appointment_id>/assessment")
def assessment(appointment_id: str):
    blocked = _admin()
    if blocked:
        return blocked
    store: CaptureStore = current_app.extensions["capture_store"]
    with store.connect() as connection:
        result = connection.execute(
            "SELECT a.*, p.assessable FROM appointment a JOIN appointment_post p USING(post)"
            " WHERE a.appointment_id=?", (appointment_id,)).fetchone()
        if not result:
            abort(404)
        row = dict(result)
        if not row["assessable"]:
            abort(404)
        today = branch_today()
        if row["post"] == "supervisor":
            evidence = _assessment(connection, row, today, current_app.config["REPO_ROOT"])
        elif row["post"] == "rail_count_filer":
            evidence = _rail_filer_evidence(connection, row, today)
        else:
            evidence = "No evidence source configured for this post"
    return render_template("appointment_assessment.html", row=row, evidence=evidence)
