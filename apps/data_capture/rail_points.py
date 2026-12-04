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
        "exceptions": [],
    }
    rows = connection.execute(
        """
        SELECT rc.rail_code, rc.line_code, rc.count_date,
               rc.oldest_tag_week, rc.oldest_qty, rc.removed_oldest_qty,
               rc.pieces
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
    removal_rows = connection.execute(
        "SELECT rail_code, line_code, removal_date, oldest_tag_week, quantity"
        " FROM rail_oldest_removal WHERE branch = ? AND removal_date BETWEEN ? AND ?",
        (branch, week_start, window_end),
    ).fetchall()
    removals: dict[tuple, list] = {}
    for row in removal_rows:
        if row["oldest_tag_week"] == review:
            removals.setdefault((row["rail_code"], row["line_code"]), []).append(row)
    colours = dict(connection.execute(
        "SELECT week_start, colour FROM tag_week_calendar"
    ).fetchall())

    register = rc.rails(connection, branch)
    per_rail: dict[str, dict] = {}
    for entry in register:
        rail = entry["rail_code"]
        per_rail[rail] = {"rail_code": rail, "rail_label": entry["rail_label"],
                          "owner_name": entry["owner_name"], "start_qty": 0,
                          "end_qty": 0, "removed_qty": 0, "sold_qty": 0,
                          "lines": 0, "line_details": [], "pieces": 0,
                          "load_date": None, "oldest_now": None, "status": "Not counted",
                          "excluded": rail in excluded_rails(branch)}
    for entry in register:
        rail = entry["rail_code"]
        agg = per_rail[rail]
        for registered_line in entry["lines"]:
            line = registered_line["line_code"]
            items = series.get((rail, line), [])
            events = removals.get((rail, line), [])
            detail = {"line_code": line, "line_label": registered_line["line_label"],
                      "start_qty": None, "end_qty": None, "removed_qty": None,
                      "sold_qty": None, "score": None, "pieces": None,
                      "count_date": None, "oldest_qty": None,
                      "oldest_colour": None, "oldest_now": None,
                      "status": "Not counted", "flags": [], "full": False}
            agg["line_details"].append(detail)
            if not items:
                continue
            latest = items[-1]
            detail["pieces"] = latest["pieces"]
            detail["count_date"] = latest["count_date"]
            reported_colour = colours.get(latest["oldest_tag_week"])
            detail["oldest_colour"] = review_colour
            if review_colour and reported_colour and reported_colour != review_colour:
                detail["reported_colour"] = reported_colour
                result["exceptions"].append({
                    "kind": "wrong_oldest_colour", "rail_code": rail,
                    "line": registered_line["line_label"],
                    "review_colour": review_colour,
                    "reported_colour": reported_colour,
                })
            elif latest["oldest_tag_week"] == review:
                detail["oldest_qty"] = latest["oldest_qty"]
            elif review and (latest["oldest_qty"] == 0 or
                             (latest["oldest_tag_week"] and latest["oldest_tag_week"] > review)):
                detail["oldest_qty"] = 0
            if detail["oldest_qty"] is not None:
                after_count = sum(r["quantity"] for r in events
                                  if r["removal_date"] >= latest["count_date"])
                detail["oldest_now"] = max(0, detail["oldest_qty"] - after_count)
                if after_count > detail["oldest_qty"]:
                    detail["flags"].append("removed more than counted")
            detail["full"] = latest["pieces"] > 500
            agg["pieces"] += latest["pieces"]
            agg["load_date"] = max(agg["load_date"] or latest["count_date"], latest["count_date"])
            recent = latest["count_date"] >= (date.fromisoformat(window_end) - timedelta(days=2)).isoformat()
            if detail["oldest_now"] == 0:
                detail["status"] = "Cleared"
            elif not recent or detail["oldest_now"] is None:
                detail["status"] = "Not counted"
            else:
                previous = items[-2] if len(items) > 1 else None
                if previous and previous["oldest_tag_week"] == review and latest["oldest_tag_week"] == review:
                    removed_between = sum(r["removed_oldest_qty"] for r in items
                                          if previous["count_date"] < r["count_date"] <= latest["count_date"])
                    removed_between += sum(r["quantity"] for r in events
                                           if previous["count_date"] < r["removal_date"] < latest["count_date"])
                    moving = previous["oldest_qty"] - latest["oldest_qty"] - removed_between > 0
                else:
                    moving = False
                detail["status"] = "Moving" if moving else "Not moving"
            if not review or agg["excluded"]:
                continue
            if detail.get("reported_colour"):
                result["unscored"].append({"rail_code": rail, "line_code": line,
                                           "reason": "wrong oldest colour"})
                continue
            first_in_week = next((r for r in items if r["count_date"] >= week_start), None)
            start_row = (items[0] if items[0]["count_date"] == window_start
                         and items[0]["oldest_tag_week"] == review else first_in_week)
            if start_row is None or start_row["oldest_tag_week"] != review:
                if start_row and start_row["oldest_tag_week"] and start_row["oldest_tag_week"] < review and start_row["oldest_qty"] > 0:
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
            removed = sum(
                r["removed_oldest_qty"] for r in items if r["count_date"] >= week_start
            ) + sum(r["quantity"] for r in events)
            end = detail["oldest_now"] if detail["oldest_now"] is not None else end
            raw_sold = start_row["oldest_qty"] - end - removed
            sold = max(0, raw_sold)
            if raw_sold < 0 or end > start_row["oldest_qty"]:
                detail["flags"].append("oldest increased")
                if end > start_row["oldest_qty"]:
                    detail["status"] = "Oldest increased"
            detail.update(start_qty=start_row["oldest_qty"], end_qty=end,
                          removed_qty=removed, sold_qty=sold,
                          score=sold / start_row["oldest_qty"] if start_row["oldest_qty"] else None)
            agg["start_qty"] += start_row["oldest_qty"]
            agg["end_qty"] += end
            agg["removed_qty"] += removed
            agg["sold_qty"] += sold
            agg["lines"] += 1

    owners = _owners(connection, branch)
    rails = []
    for agg in per_rail.values():
        details = agg["line_details"]
        known = [d["oldest_now"] for d in details if d["oldest_now"] is not None]
        agg["oldest_now"] = sum(known) if len(known) == len(details) and known else None
        agg["flags"] = sorted({flag for d in details for flag in d["flags"]})
        if agg["oldest_now"] == 0:
            agg["status"] = "Cleared"
        elif agg["oldest_now"] is not None and agg["lines"] and agg["oldest_now"] > agg["start_qty"]:
            agg["status"] = "Oldest increased"
        elif any(d["status"] == "Oldest increased" for d in details):
            agg["status"] = "Oldest increased"
        elif any(d["status"] == "Not counted" for d in details):
            agg["status"] = "Not counted"
        elif any(d["status"] == "Moving" for d in details):
            agg["status"] = "Moving"
        else:
            agg["status"] = "Not moving"
        if agg["status"] == "Oldest increased" and "oldest increased" not in agg["flags"]:
            agg["flags"].append("oldest increased")
        if window_end == week["week_end"] and agg["status"] != "Cleared":
            agg["flags"].append("change tag missed")
        for d in details:
            if window_end == week["week_end"] and d["status"] != "Cleared":
                d["flags"].append("change tag missed")
        agg["eligible"] = not agg["excluded"] and agg["lines"] > 0 and agg["start_qty"] >= MIN_START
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
    by_owner = {}
    for rail in rails:
        key = rail["owner_staff_id"] or rail["owner_name"] or rail["rail_code"]
        owner = by_owner.setdefault(key, {"owner_name": rail["owner_name"] or "Unassigned",
                                          "start_qty": 0, "end_qty": 0, "removed_qty": 0,
                                          "sold_qty": 0, "points": 0, "rail_codes": []})
        owner["rail_codes"].append(rail["rail_code"])
        if not rail["excluded"]:
            for field in ("start_qty", "end_qty", "removed_qty", "sold_qty", "points"):
                owner[field] += rail[field]
    for owner in by_owner.values():
        owner["score"] = owner["sold_qty"] / owner["start_qty"] if owner["start_qty"] else None
    result["owners"] = sorted(by_owner.values(), key=lambda o: (-o["points"], o["owner_name"]))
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
