import sqlite3
import unittest
from pathlib import Path

from apps.data_capture import rail_points as rp

ROOT = Path(__file__).resolve().parents[1]


def _db():
    c = sqlite3.connect(":memory:")
    c.row_factory = sqlite3.Row
    c.executescript("""
    CREATE TABLE staff (staff_id TEXT PRIMARY KEY, full_name TEXT);
    CREATE TABLE tag_week_calendar (week_start TEXT PRIMARY KEY, week_end TEXT,
        colour TEXT, active INTEGER DEFAULT 1);
    CREATE TABLE rail_register (branch TEXT, rail_code TEXT, rail_label TEXT,
        line_code TEXT, line_label TEXT, owner_staff_id TEXT, cover_staff_id TEXT,
        active INTEGER DEFAULT 1);
    CREATE TABLE rail_count (branch TEXT, rail_code TEXT, line_code TEXT,
        count_date TEXT, oldest_tag_week TEXT, oldest_qty INTEGER,
        version INTEGER DEFAULT 1);
    """)
    c.executescript((ROOT / "migrations" / "006_points_review_week.sql").read_text())
    c.executescript((ROOT / "migrations" / "012_rail_count_removed_oldest.sql").read_text())
    c.executemany("INSERT INTO tag_week_calendar (week_start, week_end, colour) VALUES (?,?,?)", [
        ("2026-10-24", "2026-10-30", "Milky White"),
        ("2026-10-31", "2026-11-06", "Orange"),
        ("2026-11-07", "2026-11-13", "Blue"),
        ("2026-11-28", "2026-12-04", "Milky White"),
    ])
    c.executemany("INSERT INTO staff VALUES (?,?)", [("a", "Anna"), ("b", "Ben"), ("c", "Cara")])
    c.executemany("INSERT INTO rail_register (branch, rail_code, rail_label, line_code, line_label, owner_staff_id)"
                  " VALUES ('luvalave',?,?,?,?,?)", [
        ("R01", "Rail 01", "x", "X", "a"),
        ("R02", "Rail 02", "y", "Y", "b"),
        ("R03", "Rail 03", "z", "Z", "c"),
        ("R08", "Clearance", "k", "K", "a"),
    ])
    c.executemany("INSERT INTO rail_count (branch, rail_code, line_code, count_date, oldest_tag_week, oldest_qty)"
                  " VALUES ('luvalave',?,?,?,?,?)", [
        ("R01", "x", "2026-11-27", "2026-10-31", 10),
        ("R01", "x", "2026-12-04", "2026-10-31", 5),
        ("R02", "y", "2026-11-28", "2026-10-31", 6),
        ("R02", "y", "2026-12-04", "2026-11-07", 3),
        ("R03", "z", "2026-11-28", "2026-10-24", 5),
        ("R08", "k", "2026-11-28", "2026-10-31", 50),
        ("R08", "k", "2026-12-04", "2026-10-31", 0),
    ])
    return c


class RailPointsTest(unittest.TestCase):
    def test_ranking_and_points(self):
        c = _db()
        res = rp.compute_week(c, "luvalave", "2026-11-28", today="2026-12-05")
        self.assertEqual(res["review_colour"], "Orange")
        by_rail = {r["rail_code"]: r for r in res["rails"]}
        self.assertNotIn("R08", by_rail)
        self.assertEqual((by_rail["R02"]["rank"], by_rail["R02"]["points"]), (1, 5))
        self.assertEqual((by_rail["R01"]["rank"], by_rail["R01"]["points"]), (2, 3))
        self.assertEqual([u["rail_code"] for u in res["unscored"]], ["R03"])

    def test_month_totals(self):
        c = _db()
        totals = rp.month_totals(c, "luvalave", "2026-12", today="2026-12-05")
        self.assertEqual([(t["owner_name"], t["points"]) for t in totals],
                         [("Ben", 5), ("Anna", 3)])

    def test_review_override(self):
        c = _db()
        c.execute("INSERT INTO points_review_week (branch, week_start, review_week_start)"
                  " VALUES ('luvalave', '2026-11-28', '2026-11-07')")
        res = rp.compute_week(c, "luvalave", "2026-11-28", today="2026-12-05")
        self.assertEqual(res["review_colour"], "Blue")

    def test_small_rail_not_ranked(self):
        c = _db()
        c.execute("UPDATE rail_count SET oldest_qty = 4 WHERE rail_code = 'R01' AND count_date = '2026-11-27'")
        res = rp.compute_week(c, "luvalave", "2026-11-28", today="2026-12-05")
        r01 = next(r for r in res["rails"] if r["rail_code"] == "R01")
        self.assertFalse(r01["eligible"])
        self.assertEqual(r01["points"], 0)


    def test_removed_deducted_within_week_and_floored(self):
        c = _db()
        c.execute("UPDATE rail_count SET oldest_qty = 20 WHERE rail_code = 'R01' AND count_date = '2026-11-27'")
        c.execute("UPDATE rail_count SET oldest_qty = 10 WHERE rail_code = 'R01' AND count_date = '2026-12-04'")
        c.execute("UPDATE rail_count SET removed_oldest_qty = 6 WHERE rail_code = 'R01' AND count_date = '2026-12-04'")
        rail = next(r for r in rp.compute_week(c, "luvalave", "2026-11-28", today="2026-12-05")["rails"]
                    if r["rail_code"] == "R01")
        self.assertEqual((rail["removed_qty"], rail["sold_qty"]), (6, 4))
        c.execute("UPDATE rail_count SET removed_oldest_qty = 15 WHERE rail_code = 'R01' AND count_date = '2026-12-04'")
        rail = next(r for r in rp.compute_week(c, "luvalave", "2026-11-28", today="2026-12-05")["rails"]
                    if r["rail_code"] == "R01")
        self.assertEqual((rail["removed_qty"], rail["sold_qty"]), (15, 0))

    def test_removed_on_start_snapshot_is_not_counted(self):
        c = _db()
        c.execute("UPDATE rail_count SET removed_oldest_qty = 8 WHERE rail_code = 'R01' AND count_date = '2026-11-27'")
        rail = next(r for r in rp.compute_week(c, "luvalave", "2026-11-28", today="2026-12-05")["rails"]
                    if r["rail_code"] == "R01")
        self.assertEqual((rail["removed_qty"], rail["sold_qty"]), (0, 5))

if __name__ == "__main__":
    unittest.main()
