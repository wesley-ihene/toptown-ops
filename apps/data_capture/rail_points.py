"""Best Seller Points - weekly oldest-tag sell-through per rail.

Movement is inferred from rail counts, with change tags, clearance moves,
and rags deducted from the oldest-tag sell-through.
"""
from __future__ import annotations

import sqlite3
from collections import Counter
from datetime import date, timedelta

from . import rail_counts as rc

# Mixed and clearance rails, per branch (rail codes differ by shop).
EXCLUDED_RAILS_BY_BRANCH = {
    "luvalave": frozenset({"R04", "R08", "MIX", "CLR"}),
    "bena_road": frozenset({"R25", "R26", "SCLR"}),
}
EXCLUDED_RAILS = EXCLUDED_RAILS_BY_BRANCH["luvalave"]  # kept for older callers


def excluded_rails(branch: str) -> frozenset:
    return EXCLUDED_RAILS_BY_BRANCH.get(branch, frozenset())
POINTS = (5, 3, 1)
MIN_START = 5
DEFAULT_REVIEW_OFFSET_DAYS = 28
POINTS_START = "2026-11-28"  # first points week


def _dm(iso: str) -> str:
    return "%s/%s" % (iso[8:10], iso[5:7])


def review_week_for(connection, branch, week_start):
    row = connection.execute(
        "SELECT review_week_start FROM points_review_week"
        " WHERE branch = ? AND week_start = ?",
        (branch, week_start),
    ).fetchone()
    if row:
        return row["review_week_start"]
    target = (date.fromisoformat(week_start)
              - timedelta(days=DEFAULT_REVIEW_OFFSET_DAYS)).isoformat()
    row = connection.execute(
        "SELECT week_start FROM tag_week_calendar WHERE week_start = ? AND active = 1",
        (target,),
    ).fetchone()
    return row["week_start"] if row else None


def _owners(connection, branch):
    rows = connection.execute(
        """
        SELECT r.rail_code, r.rail_label, r.owner_staff_id, s.full_name
          FROM rail_register r
          LEFT JOIN staff s ON s.staff_id = r.owner_staff_id
         WHERE r.branch = ? AND r.active = 1
        """,
        (branch,),
    ).fetchall()
    by_rail: dict[str, list] = {}
    for row in rows:
        by_rail.setdefault(row["rail_code"], []).append(row)
    owners = {}
    for rail, items in by_rail.items():
        common = Counter((i["owner_staff_id"], i["full_name"]) for i in items)
        (staff_id, name), _ = common.most_common(1)[0]
        owners[rail] = {"rail_label": items[0]["rail_label"],
                        "owner_staff_id": staff_id, "owner_name": name}
    return owners


def compute_week(connection, branch, week_start, today=None):
    today = today or rc.branch_today()
    week = connection.execute(
        "SELECT week_start, week_end, colour FROM tag_week_calendar WHERE week_start = ?",
        (week_start,),
    ).fetchone()
    if week is None:
        raise ValueError("Week %s is not in the tag calendar." % week_start)
    review = review_week_for(connection, branch, week_start)
    review_colour = None
    if review:
        row = connection.execute(
            "SELECT colour FROM tag_week_calendar WHERE week_start = ?", (review,)
        ).fetchone()
        review_colour = row["colour"] if row else None
    window_start = (date.fromisoformat(week_start) - timedelta(days=1)).isoformat()
    window_end = min(week["week_end"], today)
    result = {
        "branch": branch,
        "week_start": week["week_start"],
        "week_end": week["week_end"],
        "colour": week["colour"],
        "review_week_start": review,
        "review_colour": review_colour,
        "window_start": window_start,
        "window_end": window_end,
        "in_progress": week["week_end"] >= today,
        "rails": [],
        "unscored": [],
    }
    if not review:
        return result
    rows = connection.execute(
        """
        SELECT rc.rail_code, rc.line_code, rc.count_date,
               rc.oldest_tag_week, rc.oldest_qty, rc.removed_oldest_qty
          FROM rail_count rc
         WHERE rc.branch = ? AND rc.count_date BETWEEN ? AND ?
           AND rc.line_code IS NOT NULL
           AND rc.version = (
               SELECT MAX(v.version) FROM rail_count v
                WHERE v.branch = rc.branch AND v.rail_code = rc.rail_code
                  AND v.line_code = rc.line_code AND v.count_date = rc.count_date)
         ORDER BY rc.rail_code, rc.line_code, rc.count_date
        """,
        (branch, window_start, window_end),
    ).fetchall()
    series: dict[tuple, list] = {}
    for row in rows:
        series.setdefault((row["rail_code"], row["line_code"]), []).append(row)

    per_rail: dict[str, dict] = {}
    for (rail, line), items in series.items():
        if rail in excluded_rails(branch):
            continue
        start_row = next((r for r in items if r["oldest_tag_week"] == review), None)
        if start_row is None:
            if any(r["oldest_tag_week"] and r["oldest_tag_week"] < review
                   and r["oldest_qty"] > 0 for r in items):
                result["unscored"].append({"rail_code": rail, "line_code": line,
                                           "reason": "an older colour is still on this line"})
            continue
        last = items[-1]
        if last["oldest_tag_week"] == review:
            end = last["oldest_qty"]
        elif last["oldest_qty"] == 0 or (
                last["oldest_tag_week"] and last["oldest_tag_week"] > review):
            end = 0
        else:
            result["unscored"].append({"rail_code": rail, "line_code": line,
                                       "reason": "oldest tag not reported at end of week"})
            continue
        agg = per_rail.setdefault(rail, {"rail_code": rail, "start_qty": 0,
                                         "end_qty": 0, "removed_qty": 0, "lines": 0})
        agg["start_qty"] += start_row["oldest_qty"]
        agg["end_qty"] += end
        agg["removed_qty"] += sum(
            r["removed_oldest_qty"] for r in items if r["count_date"] >= week_start
        )
        agg["lines"] += 1

    owners = _owners(connection, branch)
    rails = []
    for agg in per_rail.values():
        agg["sold_qty"] = max(0, agg["start_qty"] - agg["end_qty"] - agg["removed_qty"])
        agg["eligible"] = agg["start_qty"] >= MIN_START
        agg["score"] = agg["sold_qty"] / agg["start_qty"] if agg["start_qty"] else None
        agg.update(owners.get(agg["rail_code"], {"rail_label": agg["rail_code"],
                                                 "owner_staff_id": None,
                                                 "owner_name": None}))
        agg["rank"] = None
        agg["points"] = 0
        rails.append(agg)
    ranked = sorted(
        (r for r in rails if r["eligible"] and r["sold_qty"] > 0),
        key=lambda r: (-r["score"], -r["sold_qty"], r["rail_code"]),
    )
    rank, previous = 0, None
    for position, r in enumerate(ranked, start=1):
        key = (r["score"], r["sold_qty"])
        if key != previous:
            rank, previous = position, key
        r["rank"] = rank
        r["points"] = POINTS[rank - 1] if rank <= len(POINTS) else 0
    rails.sort(key=lambda r: (r["rank"] is None, r["rank"] or 0, r["rail_code"]))
    result["rails"] = rails
    return result


def month_totals(connection, branch, month, today=None):
    """Points per staff member for weeks ending in this month (YYYY-MM)."""
    today = today or rc.branch_today()
    weeks = connection.execute(
        "SELECT week_start FROM tag_week_calendar WHERE active = 1"
        " AND substr(week_end, 1, 7) = ? AND week_start <= ?"
        " AND week_start >= ? ORDER BY week_start",
        (month, today, POINTS_START),
    ).fetchall()
    totals: dict[str, dict] = {}
    for w in weeks:
        for r in compute_week(connection, branch, w["week_start"], today=today)["rails"]:
            if not r["points"]:
                continue
            name = r["owner_name"] or r["rail_code"]
            totals.setdefault(name, {"owner_name": name, "points": 0})
            totals[name]["points"] += r["points"]
    return sorted(totals.values(), key=lambda t: (-t["points"], t["owner_name"]))


def whatsapp_text(result, totals, month):
    if not result:
        return ""
    lines = ["*BEST SELLER POINTS* \U0001F3C6", ""]
    lines.append("Week %s to %s - oldest tag: *%s*%s" % (
        _dm(result["week_start"]), _dm(result["week_end"]),
        result["review_colour"] or "not set",
        " (so far)" if result["in_progress"] else ""))
    lines.append("")
    scored = [r for r in result["rails"] if r["points"]]
    if not scored:
        lines.append("No rail has scored yet this week.")
    for r in scored:
        lines.append("%d. %s (%s) - %d of %d sold (%d%%) - *%d pts*" % (
            r["rank"], r["owner_name"] or "?", r["rail_code"], r["sold_qty"],
            r["start_qty"], round(r["score"] * 100), r["points"]))
    month_name = date.fromisoformat(month + "-01").strftime("%B %Y")
    lines += ["", "*%s totals*" % month_name]
    if not totals:
        lines.append("No points yet.")
    for t in totals:
        lines.append("%s - %d pts" % (t["owner_name"], t["points"]))
    lines += ["", "Keep showing your old stock to every customer \U0001F64F", "Management"]
    return "\n".join(lines)


def main(argv=None):
    import argparse
    parser = argparse.ArgumentParser(description="Best Seller Points for one week.")
    parser.add_argument("--db", default="data/capture.sqlite3")
    parser.add_argument("--branch", default="luvalave")
    parser.add_argument("--week", help="week_start YYYY-MM-DD (default: current week)")
    parser.add_argument("--today", help="treat this date as today (YYYY-MM-DD)")
    args = parser.parse_args(argv)
    connection = sqlite3.connect(args.db)
    connection.row_factory = sqlite3.Row
    try:
        today = args.today or rc.branch_today()
        week = args.week or (rc.current_week(connection, today) or {}).get("week_start")
        if not week:
            raise SystemExit("No calendar week covers %s." % today)
        result = compute_week(connection, args.branch, week, today=today)
        month = result["week_end"][:7]
        print(whatsapp_text(result, month_totals(connection, args.branch, month, today), month))
        print("\n--- detail ---")
        for r in result["rails"]:
            print("%-5s %-22s start %3d end %3d removed %3d sold %3d %s pts %d%s" % (
                r["rail_code"], (r["owner_name"] or "?")[:22], r["start_qty"],
                r["end_qty"], r["removed_qty"], r["sold_qty"],
                ("%3d%%" % round(r["score"] * 100)) if r["score"] is not None else "  - ",
                r["points"], "" if r["eligible"] else "  (under %d, not ranked)" % MIN_START))
        for u in result["unscored"]:
            print("not scored: %s %s - %s" % (u["rail_code"], u["line_code"], u["reason"]))
    finally:
        connection.close()


if __name__ == "__main__":
    main()
