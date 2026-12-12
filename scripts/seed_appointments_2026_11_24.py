#!/usr/bin/env python3
"""Seed only appointment dates stated in the 24 November management brief.

Unknown/disputed starts and open-ended deputy roles are deliberately absent.
Historical spells end on 20 November; weekly terms begin on 21 November.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import sqlite3
from uuid import uuid4

from apps.data_capture.db import CaptureStore
from packages.appointments import export_register
from packages.common.paths import REPO_ROOT

SOURCE = "Management brief 2026-11-24"
ROWS = (
    ("bena_road", "pricing_clerk", "Doris Billy", "substantive", "2026-10-18", "2026-11-20"),
    ("bena_road", "pricing_clerk", "Doris Billy", "substantive", "2026-11-21", "2026-11-27"),
    ("luvalave", "supervisor", "Erick Tobby", "acting", "2026-11-19", "2026-11-20"),
    ("luvalave", "supervisor", "Erick Tobby", "acting", "2026-11-21", "2026-11-27"),
    ("lae_malaita", "supervisor", "Anita Tangoi", "acting", "2026-11-19", "2026-11-20"),
    ("lae_malaita", "supervisor", "Anita Tangoi", "acting", "2026-11-21", "2026-11-27"),
    ("lae_malaita", "supervisor", "Liab Yawano", "cover", "2026-11-24", "2026-11-26"),
    ("lae_malaita", "supervisor", "Kerri Iki", "cover", "2026-11-24", "2026-11-26"),
    ("lae_malaita", "rail_count_filer", "Matthew Manu", "substantive", "2026-11-16", "2026-11-20"),
    ("lae_malaita", "rail_count_filer", "Matthew Manu", "substantive", "2026-11-21", "2026-11-27"),
    ("lae_5th_street", "pricing_clerk", "Joycelyn Alu", "substantive", "2026-11-10", "2026-11-20"),
    ("lae_5th_street", "pricing_clerk", "Joycelyn Alu", "substantive", "2026-11-21", "2026-11-27"),
)


def seed(db_path: str | Path, root: str | Path) -> tuple[int, bool]:
    store = CaptureStore(db_path)
    store.initialize()
    inserted = 0
    with store.transaction() as connection:
        for branch, post, holder, basis, start, end in ROWS:
            existing = connection.execute(
                "SELECT holder_name,basis,end_date FROM appointment WHERE branch=? AND post=? AND start_date=? AND holder_name=?",
                (branch, post, start, holder)).fetchone()
            if existing:
                if (existing["holder_name"], existing["basis"], existing["end_date"]) != (holder, basis, end):
                    raise ValueError(f"Conflicting existing appointment: {branch} {post} {start}")
                continue
            staff = connection.execute(
                "SELECT staff_id FROM staff WHERE branch=? AND full_name=? COLLATE NOCASE",
                (branch, holder)).fetchone()
            connection.execute(
                "INSERT INTO appointment (appointment_id,branch,post,staff_id,holder_name,basis,start_date,end_date,appointed_by,decision_note)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)",
                (str(uuid4()), branch, post, staff["staff_id"] if staff else None,
                 holder, basis, start, end, SOURCE,
                 "Dated appointment from management brief; weekly renewal from 21 Nov"),
            )
            inserted += 1
    with store.connect() as connection:
        exported = export_register(connection, root, on_date="2026-11-24")
    return inserted, exported


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=str(REPO_ROOT / "data" / "capture.sqlite3"))
    parser.add_argument("--root", default=str(REPO_ROOT))
    args = parser.parse_args()
    try:
        count, exported = seed(args.db, args.root)
    except (ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(f"Inserted {count} dated appointments; exported={int(exported)}")
    if not exported:
        raise SystemExit(1)
