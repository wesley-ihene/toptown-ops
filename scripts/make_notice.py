#!/usr/bin/env python3
"""
make_notice.py — generate the 7:30 AM TopTown Clothing WhatsApp bale-release notice
from the DAILY BALE SUMMARY (RELEASED TO RAIL) reports in capture.sqlite3.

Usage:
    python3 make_notice.py                 # uses the latest report date in the DB
    python3 make_notice.py --date 2026-07-31
    python3 make_notice.py --time "9:00 AM"
"""

import argparse
from datetime import date as calendar_date
import json
import os
import re
import sqlite3
import sys

from packages.branch_registry import active_branch_slugs

DB_PATH = os.path.expanduser("~/.openclaw/workspace/toptown-ops/data/capture.sqlite3")
OUT_DIR = os.path.expanduser("~/.openclaw/workspace/toptown-ops/reports/whatsapp_notice")

BRANCHES = [
    ("waigani",        "[POM – WAIGANI BRANCH]"),
    ("bena_road",      "[GOROKA – BENA ROAD]"),
    ("lae_malaita",    "[LAE – MALAITA STREET SHOP]"),
    ("lae_5th_street", "[LAE – 5TH STREET SHOP]"),
    ("luvalave",        "[GOROKA – LUVALAVE]"),
]

ALIASES = {
    "mix clothing ulc new quality": "Mix Clothing UCL New Quality",
    "mix clothing ucl new quality": "Mix Clothing UCL New Quality",
    "mix clothing ucl( new quality)": "Mix Clothing UCL New Quality",
    "mix clothing ucl (new quality)": "Mix Clothing UCL New Quality",
    "gridles": "Girdles",
    "ladies comaflage clothing": "Ladies Camouflage Clothing",
    "osh": "OSH",
    "ccr cream": "CCR Cream",
}

KEEP_CASE = {"UCL", "OSH", "CCR", "S/S", "XL", "XXL", "M6PKP"}


def clean_name(raw):
    name = re.sub(r"\s+", " ", raw.strip())
    key = name.lower()
    if key in ALIASES:
        return ALIASES[key]
    words = []
    for w in name.split(" "):
        if w.upper() in KEEP_CASE:
            words.append(w.upper())
        elif w.lower() == "t-shirt":
            words.append("T-Shirt")
        else:
            words.append(w[:1].upper() + w[1:].lower() if w else w)
    return " ".join(words)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="report date YYYY-MM-DD (default: latest in DB)")
    ap.add_argument("--time", default="9:00 AM", help='release start time, e.g. "9:00 AM"')
    args = ap.parse_args()

    con = sqlite3.connect("file:%s?mode=ro" % DB_PATH, uri=True)
    cur = con.cursor()

    date = args.date
    if not date:
        row = cur.execute(
            "SELECT MAX(report_date) FROM reports WHERE report_type='pricing_stock_release'"
        ).fetchone()
        date = row[0] if row else None
    if not date:
        print("No pricing_stock_release reports found in the database.", file=sys.stderr)
        return 1

    rows = cur.execute(
        """
        SELECT r.branch, l.payload_json
        FROM reports r
        JOIN report_lines l ON l.report_id = r.report_id
        WHERE r.report_type = 'pricing_stock_release'
          AND r.report_date = ?
          AND r.version = (
              SELECT MAX(version) FROM reports r2
              WHERE r2.report_type = r.report_type
                AND r2.branch = r.branch
                AND r2.report_date = r.report_date
          )
        ORDER BY r.branch, l.sequence_no
        """,
        (date,),
    ).fetchall()
    con.close()

    if not rows:
        print("No released-to-rail lines found for %s." % date, file=sys.stderr)
        return 1

    per_branch = {}
    for branch, payload in rows:
        try:
            item = clean_name(json.loads(payload).get("item_name", ""))
        except (json.JSONDecodeError, AttributeError):
            continue
        if not item:
            continue
        items = per_branch.setdefault(branch, [])
        if item.lower() not in (i.lower() for i in items):
            items.append(item)

    active_branches = set(active_branch_slugs(calendar_date.fromisoformat(date)))
    lines = ["\U0001F4CB TODAY'S BALE RELEASE – TOPTOWN CLOTHING", ""]
    for key, display in BRANCHES:
        if key in active_branches and per_branch.get(key):
            lines.append(display)
            lines.append("\U0001F4E6 " + " | ".join(per_branch[key]))
            lines.append("")
    for key in per_branch:
        if key not in [b[0] for b in BRANCHES]:
            lines.append("[%s]" % key.replace("_", " ").upper())
            lines.append("\U0001F4E6 " + " | ".join(per_branch[key]))
            lines.append("")
    lines.append("⏰ Release starts: %s (per shop)" % args.time)
    lines.append("⚠️ Best picks go early")
    notice = "\n".join(lines)

    os.makedirs(OUT_DIR, exist_ok=True)
    out_path = os.path.join(OUT_DIR, "%s.txt" % date)
    with open(out_path, "w", encoding="utf-8") as f:
        f.write(notice + "\n")

    print(notice)
    print("\n[saved to %s — summaries dated %s]" % (out_path, date), file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
