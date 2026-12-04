"""Rail count capture - Luvalave pilot.

Deliberately isolated from the reports/report_lines pipeline. A rail
count is filed by many people for one branch on one day, which the
UNIQUE(report_type, branch, report_date, version) constraint on
reports cannot express.
"""
from __future__ import annotations

import sqlite3
import uuid
from datetime import date, datetime, timedelta, timezone

PILOT_BRANCHES = frozenset({"luvalave", "lae_malaita", "bena_road"})

# The shops are in Papua New Guinea (UTC+10); the server runs on European
# time. Without this the server date is a day behind every morning count.
BRANCH_TZ = timezone(timedelta(hours=10))


def branch_today() -> str:
    """Today at the shops, not on the server."""
    return datetime.now(BRANCH_TZ).date().isoformat()


class RailCountError(ValueError):
    """A submission was rejected. Nothing is written."""


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def is_pilot_branch(branch: str | None) -> bool:
    return bool(branch) and branch in PILOT_BRANCHES


def rails(connection: sqlite3.Connection, branch: str) -> list[dict]:
    """The register, grouped by rail, in rail order."""
    rows = connection.execute(
        """
        SELECT r.rail_code, r.rail_label, r.line_code, r.line_label,
               owner.full_name AS owner_name, cover.full_name AS cover_name
          FROM rail_register r
          LEFT JOIN staff owner ON owner.staff_id = r.owner_staff_id
          LEFT JOIN staff cover ON cover.staff_id = r.cover_staff_id
         WHERE r.branch = ? AND r.active = 1
         ORDER BY r.rail_code, r.line_label
        """,
        (branch,),
    ).fetchall()
    grouped: dict[str, dict] = {}
    for row in rows:
        rail = grouped.setdefault(
            row["rail_code"],
            {
                "rail_code": row["rail_code"],
                "rail_label": row["rail_label"],
                "owner_name": row["owner_name"],
                "cover_name": row["cover_name"],
                "lines": [],
            },
        )
        rail["lines"].append(
            {"line_code": row["line_code"], "line_label": row["line_label"]}
        )
    return list(grouped.values())


def tag_weeks(connection: sqlite3.Connection, limit: int = 8) -> list[dict]:
    """Issued weeks, newest first, as colour-and-week options."""
    rows = connection.execute(
        """
        SELECT week_start, week_end, colour FROM tag_week_calendar
         WHERE active = 1 ORDER BY week_start DESC LIMIT ?
        """,
        (limit,),
    ).fetchall()
    return [
        {
            "week_start": row["week_start"],
            "week_end": row["week_end"],
            "colour": row["colour"],
            "label": "%s (%s to %s)"
            % (row["colour"], row["week_start"], row["week_end"]),
        }
        for row in rows
    ]


def current_week(connection: sqlite3.Connection, on: str | None = None) -> dict | None:
    """The week a date falls in, or None when the calendar has a gap."""
    on = on or branch_today()
    row = connection.execute(
        """
        SELECT week_start, week_end, colour FROM tag_week_calendar
         WHERE week_start <= ? AND week_end >= ? AND active = 1
        """,
        (on, on),
    ).fetchone()
    return dict(row) if row else None


def resolve_line(
    connection: sqlite3.Connection, branch: str, rail_code: str, text: str | None
) -> str | None:
    """A line_code, or None when the name does not resolve.

    Never matches the nearest candidate. An unresolved name is reported,
    stored verbatim, and waits for a human to add an alias.
    """
    text = (text or "").strip()
    if not text:
        return None
    row = connection.execute(
        "SELECT line_code FROM rail_register"
        " WHERE branch = ? AND rail_code = ? AND line_code = ?",
        (branch, rail_code, text),
    ).fetchone()
    if row:
        return row["line_code"]
    row = connection.execute(
        "SELECT line_code FROM rail_line_alias"
        " WHERE branch = ? AND alias_text = ? COLLATE NOCASE",
        (branch, text),
    ).fetchone()
    return row["line_code"] if row else None


def previous_count(
    connection: sqlite3.Connection,
    branch: str,
    rail_code: str,
    line_code: str | None,
    before_date: str,
) -> dict | None:
    """The most recent accepted count for this line before a date."""
    row = connection.execute(
        """
        SELECT pieces, count_date FROM rail_count
         WHERE branch = ? AND rail_code = ? AND line_code IS ?
           AND count_date < ?
         ORDER BY count_date DESC, version DESC LIMIT 1
        """,
        (branch, rail_code, line_code, before_date),
    ).fetchone()
    return dict(row) if row else None


def _int(value, label: str, errors: list[str], *, minimum: int = 0) -> int | None:
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        errors.append("%s: not a whole number." % label)
        return None
    if number < minimum:
        errors.append("%s: must be %d or more." % (label, minimum))
        return None
    return number


def submit(
    connection: sqlite3.Connection,
    *,
    branch: str,
    count_date: str,
    count_time: str | None,
    submitted_by: str,
    counted_by_staff_id: str | None = None,
    on_behalf_of: str | None = None,
    lines: list[dict],
) -> list[str]:
    """Write one person's lines for one day. All or nothing."""
    if not is_pilot_branch(branch):
        raise RailCountError("Rail count is a Luvalave pilot. %s is not enabled." % branch)
    if not lines:
        raise RailCountError("At least one line is required.")
    if not count_date or count_date > branch_today():
        raise RailCountError("Count date is required and cannot be in the future.")
    known_weeks = {week["week_start"] for week in tag_weeks(connection, limit=200)}
    errors: list[str] = []
    prepared: list[dict] = []
    seen: set[tuple] = set()
    for index, line in enumerate(lines, start=1):
        rail_code = (line.get("rail_code") or "").strip()
        raw = (line.get("line_text") or "").strip()
        label = "Rail %s / %s" % (rail_code or "?", raw or "line %d" % index)
        if not rail_code or not raw:
            errors.append("%s: rail and line are both required." % label)
            continue
        line_code = resolve_line(connection, branch, rail_code, raw)
        pieces = _int(line.get("pieces"), label + " pieces", errors)
        display = _int(line.get("display") or 0, label + " display", errors)
        oldest_qty = _int(line.get("oldest_qty") or 0, label + " oldest qty", errors)
        removed_oldest_qty = _int(
            line.get("removed_oldest_qty") or 0, label + " removed from oldest tag", errors
        )
        week = (line.get("oldest_tag_week") or "").strip()
        if not week:
            errors.append("%s: oldest tag week must be chosen." % label)
            continue
        unknown = 1 if week in {"unknown", "older"} else 0
        if not unknown and week not in known_weeks:
            errors.append("%s: tag week %s is not in the colour calendar." % (label, week))
            continue
        if pieces is None or display is None or oldest_qty is None or removed_oldest_qty is None:
            continue
        if display > pieces:
            errors.append("%s: display %d cannot exceed pieces %d." % (label, display, pieces))
        if oldest_qty > pieces:
            errors.append("%s: oldest qty %d cannot exceed pieces %d." % (label, oldest_qty, pieces))
        key = (rail_code, line_code or "raw:" + raw.lower())
        if key in seen:
            errors.append("%s: this line appears twice in one submission." % label)
        seen.add(key)
        prepared.append(
            {
                "rail_code": rail_code,
                "line_code": line_code,
                "line_text_raw": raw,
                "pieces": pieces,
                "display": display,
                "oldest_tag_week": None if unknown else week,
                "oldest_tag_unknown": unknown,
                "oldest_qty": oldest_qty,
                "removed_oldest_qty": removed_oldest_qty,
                "note_verbatim": (line.get("note") or "").strip() or None,
                "unresolved_line": 0 if line_code else 1,
            }
        )
    if errors:
        failure = RailCountError("Nothing was saved.")
        failure.errors = errors
        raise failure
    written: list[str] = []
    for row in prepared:
        count_id = str(uuid.uuid4())
        connection.execute(
            """
            INSERT INTO rail_count (
                count_id, branch, rail_code, line_code, line_text_raw,
                count_date, count_time, pieces, display,
                oldest_tag_week, oldest_tag_unknown, oldest_qty, removed_oldest_qty,
                note_verbatim, submitted_by, counted_by_staff_id,
                on_behalf_of, unresolved_line, version, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,1,?)
            """,
            (
                count_id, branch, row["rail_code"], row["line_code"],
                row["line_text_raw"], count_date, count_time, row["pieces"],
                row["display"], row["oldest_tag_week"], row["oldest_tag_unknown"],
                row["oldest_qty"], row["removed_oldest_qty"], row["note_verbatim"], submitted_by,
                counted_by_staff_id, on_behalf_of, row["unresolved_line"],
                _utc_now(),
            ),
        )
        written.append(count_id)
    return written


def completeness(connection: sqlite3.Connection, branch: str, count_date: str) -> dict:
    """What filed and what did not, for one day. Silence comes first."""
    expected = connection.execute(
        "SELECT rail_code, line_code, line_label FROM rail_register"
        " WHERE branch = ? AND active = 1",
        (branch,),
    ).fetchall()
    filed = connection.execute(
        "SELECT DISTINCT rail_code, line_code FROM rail_count"
        " WHERE branch = ? AND count_date = ?",
        (branch, count_date),
    ).fetchall()
    filed_keys = {(row["rail_code"], row["line_code"]) for row in filed}
    expected_keys = {(row["rail_code"], row["line_code"]) for row in expected}
    active_filed = filed_keys & expected_keys
    retired_filed = sorted(filed_keys - expected_keys)
    rails_expected = {row["rail_code"] for row in expected}
    rails_filed = {row["rail_code"] for row in filed}
    unresolved = connection.execute(
        "SELECT rail_code, line_text_raw, submitted_by FROM rail_count"
        " WHERE branch = ? AND count_date = ? AND unresolved_line = 1",
        (branch, count_date),
    ).fetchall()
    on_behalf = connection.execute(
        "SELECT DISTINCT on_behalf_of, submitted_by FROM rail_count"
        " WHERE branch = ? AND count_date = ? AND on_behalf_of IS NOT NULL",
        (branch, count_date),
    ).fetchall()
    return {
        "count_date": count_date,
        "rails_expected": sorted(rails_expected),
        "rails_filed": sorted(rails_filed),
        "rails_missing": sorted(rails_expected - rails_filed),
        "lines_expected": len(expected),
        "lines_filed": len(active_filed),
        "lines_filed_on_retired": [
            {"rail_code": rail, "line_code": line}
            for rail, line in retired_filed
        ],
        "lines_missing": [
            dict(row)
            for row in expected
            if (row["rail_code"], row["line_code"]) not in filed_keys
        ],
        "unresolved": [dict(row) for row in unresolved],
        "on_behalf": [dict(row) for row in on_behalf],
    }


def latest_count_date(connection: sqlite3.Connection, branch: str) -> str | None:
    """The most recent date any count exists for, so a backfill is visible."""
    row = connection.execute(
        "SELECT MAX(count_date) AS latest FROM rail_count WHERE branch = ?",
        (branch,),
    ).fetchone()
    return row["latest"] if row and row["latest"] else None


def day_payload(connection: sqlite3.Connection, branch: str, count_date: str) -> dict:
    """One day's rail counts, completeness first, every figure tiered."""
    comp = completeness(connection, branch, count_date)
    rows = connection.execute(
        """
        SELECT rc.rail_code, rc.line_code, rc.line_text_raw, r.line_label,
               rc.pieces, rc.display, rc.oldest_tag_week, rc.oldest_tag_unknown,
               rc.oldest_qty, rc.note_verbatim, rc.on_behalf_of,
               rc.count_time, rc.unresolved_line, rc.created_at
          FROM rail_count rc
          LEFT JOIN rail_register r ON r.branch = rc.branch
               AND r.rail_code = rc.rail_code AND r.line_code IS rc.line_code
         WHERE rc.branch = ? AND rc.count_date = ?
         ORDER BY rc.rail_code, rc.line_code
        """,
        (branch, count_date),
    ).fetchall()

    lines: list[dict] = []
    exceptions: list[dict] = []
    for row in rows:
        prior = previous_count(
            connection, branch, row["rail_code"], row["line_code"], count_date
        )
        label = row["line_label"] or row["line_text_raw"]
        lines.append({
            "rail_code": row["rail_code"],
            "line_code": row["line_code"],
            "line": label,
            "pieces": row["pieces"],
            "display": row["display"],
            "oldest_tag_week": row["oldest_tag_week"],
            "oldest_tag_unknown": bool(row["oldest_tag_unknown"]),
            "oldest_qty": row["oldest_qty"],
            "note": row["note_verbatim"],
            "on_behalf_of": row["on_behalf_of"],
            "count_time": row["count_time"],
            "unresolved_line": bool(row["unresolved_line"]),
            "previous_pieces": prior["pieces"] if prior else None,
            "previous_date": prior["count_date"] if prior else None,
            "posted_on": (row["created_at"] or "")[:10] or None,
            "posting_lag_days": (
                (date.fromisoformat(row["created_at"][:10])
                 - date.fromisoformat(count_date)).days
                if row["created_at"] else None
            ),
        })
        if prior and row["pieces"] > prior["pieces"]:
            exceptions.append({
                "kind": "increase_needs_source",
                "rail_code": row["rail_code"], "line": label,
                "from": prior["pieces"], "to": row["pieces"],
                "increase": row["pieces"] - prior["pieces"],
                "since": prior["count_date"], "tier": "observed",
            })
        age_days = None
        if row["oldest_tag_week"]:
            age_days = (
                date.fromisoformat(count_date)
                - date.fromisoformat(row["oldest_tag_week"])
            ).days
        if (
            row["oldest_qty"] == row["pieces"]
            and row["pieces"] >= 5
            and age_days is not None
            and age_days >= 21
        ):
            exceptions.append({
                "kind": "entire_line_oldest",
                "rail_code": row["rail_code"], "line": label,
                "pieces": row["pieces"], "weeks_old": round(age_days / 7, 1),
                "tier": "observed",
            })
        if (
            row["oldest_qty"] >= 20
            and row["oldest_qty"] < row["pieces"]
            and age_days is not None
            and age_days >= 35
        ):
            exceptions.append({
                "kind": "aged_block_past_one_cycle",
                "rail_code": row["rail_code"], "line": label,
                "oldest_qty": row["oldest_qty"], "pieces": row["pieces"],
                "weeks_old": round(age_days / 7, 1), "tier": "observed",
            })
        if row["unresolved_line"]:
            exceptions.append({
                "kind": "unresolved_line_name",
                "rail_code": row["rail_code"], "line": row["line_text_raw"],
                "tier": "observed",
            })
    retired_keys = {
        (item["rail_code"], item["line_code"])
        for item in (comp.get("lines_filed_on_retired") or [])
    }
    lags = [
        item["posting_lag_days"] for item in lines
        if item.get("posting_lag_days") is not None
        and (item.get("rail_code"), item.get("line_code")) not in retired_keys
    ]
    return {
        "signal": "rail_count",
        "branch": branch,
        "report_date": count_date,
        "generated_at": _utc_now(),
        "tiers": {
            "pieces": "observed",
            "oldest_qty": "observed",
            "movement": "inferred - not a sales figure",
        },
        "completeness": comp,
        "posting": {
            "max_lag_days": max(lags) if lags else None,
            "lines_posted_late": sum(1 for value in lags if value > 0),
        },
        "lines": lines,
        "exceptions": exceptions,
    }


def export_day(
    connection: sqlite3.Connection,
    branch: str,
    count_date: str,
    root: str | None = None,
) -> list[str]:
    """Write one day's structured record and analytics artefact.

    Two files, same payload: the structured record for lineage, and the
    analytics file the ops dashboard reads. Written to a temporary name
    and renamed, so a reader never sees a partial file.
    """
    import json
    from pathlib import Path

    from packages.common.paths import REPO_ROOT

    payload = day_payload(connection, branch, count_date)
    base = Path(root) if root else Path(REPO_ROOT)
    targets = [
        base / "records" / "structured" / "rail_count" / branch / f"{count_date}.json",
        base / "analytics" / "rail_count" / branch / f"{count_date}.json",
    ]
    body = json.dumps(payload, indent=2)
    written: list[str] = []
    for path in targets:
        path.parent.mkdir(parents=True, exist_ok=True)
        staging = path.with_name(path.name + ".tmp")
        staging.write_text(body, encoding="utf-8")
        staging.replace(path)
        written.append(str(path))
    return written
