#!/usr/bin/env python3
"""Build releases.json for the public website (toptownclothingltd.com).

Rolling window of bale releases per shop, item NAMES only. Never publishes
codes, quantities, weights, amounts, prices or GP.

Reads the release files that already exist on this server. It never opens
Bale Control's PGlite database and never logs in to any web page.
  * Capture (forms.toptownwear.com):        records/structured/pricing_stock_release/<shop>/<date>.json
  * Bale Control (bale.toptownwear.com):    records/structured_taop_preview/pricing_stock_release/<shop>/<date>.json
    (override either with --capture-root / --bale-root)

A release recorded on date D goes onto the rails at 9:00 the next morning
(same rule as scripts/bale_release_notice.py), so rail date = D + RAIL_OFFSET_DAYS.

Usage:
  python3 website_releases.py --dry-run     # print JSON + name review logs, leave web file unchanged
  python3 website_releases.py               # write the web file (atomic replace)
"""
import argparse
import datetime as dt
import json
import os
import re
import sys
import tempfile
from zoneinfo import ZoneInfo

BASE = os.path.expanduser("~/.openclaw/workspace/toptown-ops")
CAPTURE_ROOT = os.path.join(BASE, "records/structured")
BALE_ROOT = os.environ.get("TAOP_STRUCTURED_ROOT", os.path.join(BASE, "records/structured_taop_preview"))
NAME_MAP_PATH = os.environ.get("NAME_MAP", os.path.join(BASE, "config/bale_display_names.json"))
ALIAS_PATH = os.environ.get("ALIAS_MAP", os.path.join(BASE, "config/item_code_aliases.json"))
OUT_PATH = "/var/www/toptownclothingltd/releases.json"
LOG_PATH = os.environ.get("WR_LOG", os.path.join(BASE, "reports/website_releases.log"))

PNG = ZoneInfo("Pacific/Port_Moresby")
WINDOW_DAYS = 14
RAIL_OFFSET_DAYS = 1
RELEASE_TIME = "9:00 AM"

# Order and labels shown on the website.
SHOPS = [
    ("waigani", "WG", "Waigani"),
    ("lae_malaita", "MS", "Malaita Street"),
    ("lae_5th_street", "5S", "5th Street"),
    ("bena_road", "BR", "Bena Road"),
    ("luvalave", "LV", "Luvalave"),
]

NAME_FIELDS = ("display_name", "item_display_name", "customer_name")
JUNK = {"nil", "nill", "n/a", "na", "none", "test", "-", "tbc", "unknown"}
SUPPLIER_TAG = re.compile(r"\s*\b[Aa]\d{1,3}\b")  # e.g. "Pillow cover A14" -> "Pillow cover"
CODE_FIELDS = ("item_code", "code", "item_name", "item")
DESCRIPTION_FIELDS = ("description", "item_description")


def log(msg):
    line = f"{dt.datetime.now(PNG).isoformat(timespec='seconds')} {msg}"
    print(line, file=sys.stderr)
    try:
        with open(LOG_PATH, "a") as fh:
            fh.write(line + "\n")
    except OSError:
        pass


def load_map():
    try:
        with open(NAME_MAP_PATH) as fh:
            m = json.load(fh)
        return {str(k).strip().upper(): str(v).strip() for k, v in m.items() if str(v).strip()}
    except (OSError, ValueError) as e:
        log(f"WARN name map unreadable: {e}")
        return {}


def load_aliases():
    try:
        with open(ALIAS_PATH) as fh:
            return {str(k).strip().upper(): str(v).strip().upper() for k, v in json.load(fh).items()}
    except (OSError, ValueError):
        return {}


def looks_like_code(text):
    """BUMIX45, OSH, LDS3QJEAN40: no lowercase letters and no spaces."""
    return not any(c.islower() for c in text) and " " not in text.strip()


def tidy_free_text(text):
    t = SUPPLIER_TAG.sub("", text).strip(" -_/")
    t = re.sub(r"\s+", " ", t)
    if not t or t.lower() in JUNK:
        return ""
    return " ".join(w if any(c.isupper() for c in w[1:]) else w[:1].upper() + w[1:] for w in t.split(" "))


def read_json(path):
    try:
        with open(path) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None


def capture_allowed(root, slug, date):
    """Capture writes a .governance.json sidecar; respect it when present."""
    gov = read_json(os.path.join(root, "pricing_stock_release", slug, f"{date}.governance.json"))
    if gov is None:
        return True
    if gov.get("export_allowed") is False:
        return False
    return str(gov.get("status", "accepted")).lower() == "accepted"


def item_names(data, name_map, unmapped, aliases, free_text_used=None, description_used=None):
    if free_text_used is None:
        free_text_used = set()
    if description_used is None:
        description_used = set()
    names = []
    for it in data.get("items") or []:
        if not isinstance(it, dict):
            continue
        name = next((str(it[f]).strip() for f in NAME_FIELDS if it.get(f)), "")
        if not name:
            code = next((str(it[f]).strip() for f in CODE_FIELDS if it.get(f)), "")
            if not code:
                continue
            key = aliases.get(code.upper(), code.upper())
            name = name_map.get(key, "") or name_map.get(code.upper(), "")
            if name and looks_like_code(name):
                name = ""  # a map entry like "M6PKP": "M6PKP" is not a display name
            if not name:
                # Bale Control exports the supplier description alongside its code.
                # Use only readable descriptions, and record every fallback for review.
                description = next((str(it[f]).strip() for f in DESCRIPTION_FIELDS if it.get(f)), "")
                if description:
                    candidate = tidy_free_text(description)
                    if candidate and not looks_like_code(candidate) and code.upper() not in candidate.upper():
                        name = candidate
                        description_used.add(f"{code!r} -> {name!r}")
            if not name and not looks_like_code(code):
                # Typed by staff in Capture (e.g. "Ladies sport bra"): publish tidied, log for review
                name = tidy_free_text(code)
                if name:
                    free_text_used.add(f"{code!r} -> {name!r}")
                elif code.strip().lower() in JUNK:
                    continue
            if not name:
                unmapped.add(code)
                continue
        names.append(name)
    return names


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--capture-root", default=CAPTURE_ROOT)
    ap.add_argument("--bale-root", default=BALE_ROOT)
    ap.add_argument("--out", default=OUT_PATH)
    ap.add_argument("--today", help="PNG date to treat as today, YYYY-MM-DD (testing)")
    args = ap.parse_args()

    today = dt.date.fromisoformat(args.today) if args.today else dt.datetime.now(PNG).date()
    oldest_rail = today - dt.timedelta(days=WINDOW_DAYS - 1)
    name_map = load_map()
    aliases = load_aliases()
    unmapped = set()
    free_text_used = set()
    description_used = set()
    sources_seen = []

    shops_out = []
    for slug, code, label in SHOPS:
        latest = {}  # name -> rail date (ISO)
        for root, kind in ((args.capture_root, "capture"), (args.bale_root, "bale")):
            # report dates whose rail date falls in the window
            for back in range(WINDOW_DAYS + RAIL_OFFSET_DAYS):
                rec_date = today - dt.timedelta(days=back)
                rail = rec_date + dt.timedelta(days=RAIL_OFFSET_DAYS)
                if rail < oldest_rail or rail > today:
                    continue
                d = rec_date.isoformat()
                path = os.path.join(root, "pricing_stock_release", slug, f"{d}.json")
                data = read_json(path)
                if not data:
                    continue
                if kind == "capture" and not capture_allowed(root, slug, d):
                    log(f"skip {path}: governance not accepted")
                    continue
                if data.get("export_allowed") is False:
                    continue
                sources_seen.append(f"{kind}:{slug}:{d}")
                for n in item_names(data, name_map, unmapped, aliases, free_text_used, description_used):
                    r = rail.isoformat()
                    if n not in latest or r > latest[n]:
                        latest[n] = r
        if latest:
            items = sorted(({"name": n, "date": r} for n, r in latest.items()),
                           key=lambda x: (x["date"], x["name"]), reverse=True)
            items.sort(key=lambda x: x["date"], reverse=True)
            shops_out.append({"code": code, "name": label, "items": items})

    out = {
        "generated": dt.datetime.now(PNG).isoformat(timespec="minutes"),
        "window_days": WINDOW_DAYS,
        "release_time": RELEASE_TIME,
        "shops": shops_out,
    }
    if free_text_used:
        log("FREE-TEXT names published (check spelling): " + "; ".join(sorted(free_text_used)))
    if description_used:
        log("UNMAPPED codes published from descriptions (check names): " + "; ".join(sorted(description_used)))
    if unmapped:
        log("UNMAPPED codes skipped (add to config/bale_display_names.json): " + ", ".join(sorted(unmapped)))

    text = json.dumps(out, ensure_ascii=False, indent=1)
    if args.dry_run:
        print(text)
        print(f"\nsources read: {len(sources_seen)}  {' '.join(sources_seen)}", file=sys.stderr)
        return 0

    out_dir = os.path.dirname(args.out)
    fd, tmp = tempfile.mkstemp(prefix=".releases-", dir=out_dir)
    with os.fdopen(fd, "w") as fh:
        fh.write(text)
    os.chmod(tmp, 0o644)
    os.replace(tmp, args.out)
    log(f"wrote {args.out}: {sum(len(s['items']) for s in shops_out)} items, {len(shops_out)} shops, {len(sources_seen)} source files")
    return 0


if __name__ == "__main__":
    sys.exit(main())
