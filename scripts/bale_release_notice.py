#!/usr/bin/env python3
"""
Daily bale release notice for TopTown Clothing.

Produces two things from the same data:

  1. CUSTOMER POST — for the subscribed WhatsApp channel. Shop headings and
     item names only. No cost, no sales, no GP, nothing a competitor or a
     customer could work a margin out of.

  2. MANAGEMENT COPY — bales, priced quantity, known D quantity, sales and GP
     by shop, plus anything that breached policy. For Wesley only. Never post
     this to the channel.

Usage:
    python3 bale_release_notice.py                # yesterday's releases
    python3 bale_release_notice.py --date 2026-08-17
    python3 bale_release_notice.py --customer-only

Timing: the cron runs at 22:45 server time, which is 06:45 in Papua New
Guinea. At that moment the server's own date is the PNG day that has just
finished — the day whose releases go onto the shop floor at 9:00 that
morning. So the default date is simply today on the server, and the post
announces it as today's release.

Reads the files the Bale Control app writes on every release. No database
access, so nothing has to be stopped for this to run.
"""
import argparse
import datetime as dt
import json
import os
import sys

# Where the app writes its release files. Currently the preview path; after
# the pipeline cutover this becomes records/structured. Override with
# TAOP_STRUCTURED_ROOT so this script does not need editing at cutover.
DEFAULT_ROOT = os.environ.get(
    "TAOP_STRUCTURED_ROOT",
    os.path.expanduser("~/.openclaw/workspace/toptown-ops/records/structured_taop_preview"),
)

NAME_MAP_PATH = os.environ.get(
    "TAOP_BALE_NAMES",
    os.path.expanduser("~/.openclaw/workspace/toptown-ops/config/bale_display_names.json"),
)

# Shop headings exactly as they appear in the channel post.
BRANCHES = [
    ("waigani", "POM – WAIGANI BRANCH"),
    ("bena_road", "GOROKA – BENA ROAD"),
    ("luvalave", "GOROKA – LUVALAVE SHOP"),
    ("lae_malaita", "LAE – MALAITA STREET SHOP"),
    ("lae_5th_street", "LAE – 5TH STREET SHOP"),
]

# Shop names for the management copy, where the code is more useful.
MGMT_LABEL = {s: l.replace(" BRANCH", "").replace(" SHOP", "").title() for s, l in BRANCHES}

GP_FLOOR = 25.0        # below this is a purchase failure
GP_REVIEW_ABOVE = 50.0  # above this needs a pricing review


def load_name_map():
    """Item code -> the words customers should read. Missing codes fall back
    to the code itself, and are listed at the end so they can be added."""
    try:
        with open(NAME_MAP_PATH) as fh:
            return json.load(fh)
    except FileNotFoundError:
        return {}
    except json.JSONDecodeError as e:
        print(f"WARNING: {NAME_MAP_PATH} is not valid JSON ({e}) — using codes.", file=sys.stderr)
        return {}


def read_release(root, slug, date):
    path = os.path.join(root, "pricing_stock_release", slug, f"{date}.json")
    try:
        with open(path) as fh:
            return json.load(fh)
    except FileNotFoundError:
        return None
    except json.JSONDecodeError as e:
        print(f"WARNING: {path} unreadable ({e}) — skipped.", file=sys.stderr)
        return None


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def pricing_exception(item):
    """Return the management-copy GP classification for one released item."""
    gp = num(item.get("gp_pct"))
    if gp < 0:
        return "CRITICAL", f"{gp:.2f}% (sold below cost)"
    if gp < GP_FLOOR:
        return "FAILURE", f"{gp:.2f}% (below the {GP_FLOOR:.0f}% floor)"
    if gp > GP_REVIEW_ABOVE:
        return "REVIEW", f"{gp:.2f}% (check pricing is fair)"
    return None


def pricing_exceptions_for_date(root, date):
    """Read the preview release tree and return per-branch management flags."""
    result = {}
    for slug, _ in BRANCHES:
        release = read_release(root, slug, date)
        if not release:
            continue
        flags = []
        for item in release.get("items") or []:
            classified = pricing_exception(item)
            if classified is None:
                continue
            level, detail = classified
            flags.append({
                "level": level,
                "bale_id": item.get("bale_id"),
                "item_name": item.get("item_name"),
                "gp_pct": num(item.get("gp_pct")),
                "message": detail,
                "source_record": f"pricing_stock_release/{slug}/{date}.json",
            })
        result[slug] = flags
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", help="release date, YYYY-MM-DD (default: today on this server)")
    ap.add_argument("--root", default=DEFAULT_ROOT)
    ap.add_argument("--customer-only", action="store_true")
    ap.add_argument("--management-only", action="store_true")
    args = ap.parse_args()

    date = args.date or dt.date.today().isoformat()
    names = load_name_map()

    shops = []
    unmapped = set()
    for slug, heading in BRANCHES:
        data = read_release(args.root, slug, date)
        if not data:
            continue
        items = data.get("items") or []
        if not items:
            continue
        # One entry per item, however many bales of it went out — a customer
        # does not care that there were three of the same thing.
        display, seen = [], set()
        for it in items:
            code = (it.get("item_name") or "").strip()
            if not code:
                continue
            if code not in names:
                unmapped.add(code)
            label = names.get(code, code)
            if label not in seen:
                seen.add(label)
                display.append(label)
        shops.append({
            "slug": slug,
            "heading": heading,
            "display": display,
            "items": items,
            "metrics": data.get("metrics") or {},
        })

    if not shops:
        print(f"No bale releases recorded for {date}. Nothing to post.")
        return 0

    # ---- customer post -----------------------------------------------------
    if not args.management_only:
        out = ["📋 TODAY'S BALE RELEASE – TOPTOWN CLOTHING", ""]
        for s in shops:
            out.append(f"[{s['heading']}]")
            out.append("📦 " + " | ".join(s["display"]))
            out.append("")
        out.append("⏰ Release starts: 9:00 AM (per shop)")
        out.append("⚠️ Best picks go early")
        print("\n".join(out))

    if args.customer_only:
        if unmapped:
            print(f"\n[not posted] codes with no customer name yet: {', '.join(sorted(unmapped))}",
                  file=sys.stderr)
        return 0

    # ---- management copy ---------------------------------------------------
    print("\n" + "=" * 60)
    print(f"MANAGEMENT COPY — bale releases {date}  (DO NOT POST TO CHANNEL)")
    print("=" * 60)
    print(f"{'shop':22}{'bales':>7}{'pieces':>9}{'D qty':>9}{'sales K':>13}{'GP%':>8}")

    t_bales = t_qty = t_sales = t_cost = 0.0
    t_damaged = 0.0
    d_coverage_complete = True
    d_has_count = False
    flags = []
    for s in shops:
        m = s["metrics"]
        bales = int(num(m.get("bales_released")))
        qty = int(num(m.get("total_qty")))
        damaged = m.get("damaged_quantity")
        if damaged is not None:
            t_damaged += num(damaged)
            d_has_count = True
        coverage = m.get("damaged_quantity_coverage")
        if coverage != "COMPLETE":
            d_coverage_complete = False
        d_display = "—" if damaged is None else f"{num(damaged):g}{'*' if coverage != 'COMPLETE' else ''}"
        sales = num(m.get("total_amount"))
        cost = num(m.get("total_cost"))
        gp = num(m.get("gp_pct"))
        t_bales += bales; t_qty += qty; t_sales += sales; t_cost += cost
        print(f"{MGMT_LABEL[s['slug']]:22}{bales:>7}{qty:>9}{d_display:>9}{sales:>13,.2f}{gp:>8.2f}")

        for it in s["items"]:
            classified = pricing_exception(it)
            if classified is None:
                continue
            level, detail = classified
            ref = f"{MGMT_LABEL[s['slug']]} #{it.get('bale_id')} {it.get('item_name')}"
            flags.append(f"  {level:<10} {ref} — {detail}")

    total_gp = ((t_sales - t_cost) / t_sales * 100) if t_sales else 0.0
    d_total = "—" if not d_has_count else f"{t_damaged:g}{'*' if not d_coverage_complete else ''}"
    print(f"{'TOTAL':22}{int(t_bales):>7}{int(t_qty):>9}{d_total:>9}{t_sales:>13,.2f}{total_gp:>8.2f}")
    if not d_coverage_complete:
        print("* D quantity covers five-grade bales only; older bale damage counts are unknown.")
    print(f"\nGross profit: K{t_sales - t_cost:,.2f} on K{t_sales:,.2f} of sales")

    if flags:
        print("\nNEEDS ATTENTION")
        for f in sorted(flags):
            print(f)

    if unmapped:
        print("\nITEM CODES WITH NO CUSTOMER NAME — these appeared as codes in the post:")
        for c in sorted(unmapped):
            print(f"  {c}")
        print(f"Add them to {NAME_MAP_PATH}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
