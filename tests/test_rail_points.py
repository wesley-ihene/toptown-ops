import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from analytics.phase4_portal import _load_rail_week
from apps.dashboard_ui.routes import _render_rail_panel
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
        count_date TEXT, oldest_tag_week TEXT, oldest_qty INTEGER, pieces INTEGER DEFAULT 0,
        version INTEGER DEFAULT 1);
    """)
    c.executescript((ROOT / "migrations" / "006_points_review_week.sql").read_text())
    c.executescript((ROOT / "migrations" / "012_rail_count_removed_oldest.sql").read_text())
    c.executescript((ROOT / "migrations" / "018_rail_oldest_removal.sql").read_text())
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
        ("R02", "y", "2026-12-04", "2026-10-31", 1),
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
        self.assertTrue(by_rail["R08"]["excluded"])
        self.assertIsNone(by_rail["R08"]["rank"])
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

    def test_wrong_latest_colour_is_unavailable_and_an_exception(self):
        c = _db()
        c.execute("INSERT INTO points_review_week (branch, week_start, review_week_start)"
                  " VALUES ('luvalave', '2026-11-28', '2026-11-07')")
        week = rp.compute_week(c, "luvalave", "2026-11-28", today="2026-12-05")
        r01 = next(rail for rail in week["rails"] if rail["rail_code"] == "R01")
        line = r01["line_details"][0]
        self.assertEqual(line["oldest_colour"], "Blue")
        self.assertEqual(line["reported_colour"], "Orange")
        self.assertIsNone(line["oldest_qty"])
        self.assertIsNone(line["sold_qty"])
        self.assertEqual(r01["lines"], 0)
        self.assertIn({"kind": "wrong_oldest_colour", "rail_code": "R01", "line": "X",
                       "review_colour": "Blue", "reported_colour": "Orange"},
                      week["exceptions"])

        html = _render_rail_panel({"completeness": {}, "exceptions": []}, "luvalave", week)
        self.assertIn("Blue: not reported (owner reported Orange)</td><td>not available</td>", html)
        self.assertIn("wrong oldest colour", html)
        self.assertIn("<details><summary>Exceptions (", html)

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

    def test_bena_r07_lines_load_and_excluded_rails(self):
        c = _db()
        c.execute("INSERT INTO points_review_week (branch, week_start, review_week_start)"
                  " VALUES ('bena_road', '2026-11-28', '2026-11-07')")
        c.executemany("INSERT INTO rail_register (branch, rail_code, rail_label, line_code, line_label, owner_staff_id)"
                      " VALUES ('bena_road',?,?,?,?,?)", [
            ("R07", "Rail 07", "tie_shirts", "Ladies tie shirts", "a"),
            ("R07", "Rail 07", "collar_shirts", "Ladies collar shirts", "a"),
            ("R25", "Mixed", "mixed", "Mixed", "b"),
            ("R26", "Clearance", "clearance", "Clearance", "b"),
            ("SCLR", "Shoe clearance", "shoes", "Shoes", "b"),
        ])
        c.executemany("INSERT INTO rail_count (branch, rail_code, line_code, count_date,"
                      " oldest_tag_week, oldest_qty, pieces, removed_oldest_qty) VALUES (?,?,?,?,?,?,?,?)", [
            ("bena_road", "R07", "tie_shirts", "2026-11-27", "2026-11-07", 174, 1193, 0),
            ("bena_road", "R07", "collar_shirts", "2026-11-27", "2026-11-07", 53, 383, 0),
            ("bena_road", "R07", "tie_shirts", "2026-12-02", "2026-11-07", 0, 1048, 170),
            ("bena_road", "R07", "collar_shirts", "2026-12-02", "2026-11-07", 0, 307, 30),
            ("bena_road", "R25", "mixed", "2026-12-02", "2026-11-07", 10, 20, 0),
            ("bena_road", "R26", "clearance", "2026-12-02", "2026-11-07", 10, 20, 0),
            ("bena_road", "SCLR", "shoes", "2026-12-02", "2026-11-07", 10, 20, 0),
        ])
        result = rp.compute_week(c, "bena_road", "2026-11-28", today="2026-12-03")
        rails = {r["rail_code"]: r for r in result["rails"]}
        r07 = rails["R07"]
        self.assertEqual(result["review_colour"], "Blue")
        self.assertEqual((r07["start_qty"], r07["removed_qty"], r07["end_qty"], r07["sold_qty"]),
                         (227, 200, 0, 27))
        self.assertEqual(r07["pieces"], 1355)
        self.assertTrue(next(line for line in r07["line_details"]
                             if line["line_code"] == "tie_shirts")["full"])
        self.assertEqual(result["owners"][0]["sold_qty"], 27)
        for code in ("R25", "R26", "SCLR"):
            self.assertTrue(rails[code]["excluded"])
            self.assertIsNone(rails[code]["rank"])

    def test_dashboard_oldest_tags_use_selected_day_and_weekly_calculation(self):
        c = _db()
        c.execute("INSERT INTO rail_count (branch, rail_code, line_code, count_date,"
                  " oldest_tag_week, oldest_qty, pieces, removed_oldest_qty)"
                  " VALUES ('luvalave', 'R01', 'x', '2026-12-02', '2026-10-31', 6, 501, 3)")
        week = rp.compute_week(c, "luvalave", "2026-11-28", today="2026-12-03")
        r01 = next(rail for rail in week["rails"] if rail["rail_code"] == "R01")
        self.assertEqual((r01["start_qty"], r01["removed_qty"], r01["sold_qty"]),
                         (10, 3, 1))
        self.assertEqual((r01["line_details"][0]["oldest_colour"],
                          r01["line_details"][0]["oldest_qty"],
                          r01["line_details"][0]["pieces"]), ("Orange", 6, 501))

        payload = {
            "completeness": {"lines_filed": 1, "lines_expected": 4},
            "exceptions": [{"kind": "increase_needs_source", "rail_code": "R01",
                            "line": "X", "increase": 10, "since": "2026-11-28",
                            "from": 491, "to": 501}],
        }
        html = _render_rail_panel(payload, "luvalave", week)
        self.assertIn("Oldest % of line", html)
        self.assertIn("rail full", html)
        self.assertIn("<td>501 <small>(2026-12-02)</small> <strong>rail full</strong>", html)
        self.assertIn("<tr><th>R01</th><td>Anna</td><td>501</td><td>6</td><td>10</td></tr>", html)
        self.assertNotIn("Sold this week", html)
        self.assertLess(html.index("<td>50</td>"), html.index("<td>6</td>"))
        self.assertLess(html.index("Rail totals"), html.index("<details>"))
        self.assertIn("<details><summary>Exceptions (2)</summary>", html)
        self.assertIn("increase needs source", html)

    def test_dashboard_week_loader_is_read_only_and_branch_scoped(self):
        c = _db()
        c.commit()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db_path = root / "data" / "capture.sqlite3"
            db_path.parent.mkdir()
            with sqlite3.connect(db_path) as target:
                c.backup(target)
            with patch.dict("os.environ", {"TOPTOWN_CAPTURE_DB": str(db_path)}):
                week = _load_rail_week(branch="luvalave", report_date="2026-12-03", root=root)
                self.assertEqual(week["window_end"], "2026-12-03")
                self.assertEqual({rail["rail_code"] for rail in week["rails"]},
                                 {"R01", "R02", "R03", "R08"})
                other = _load_rail_week(branch="bena_road", report_date="2026-12-03", root=root)
                self.assertEqual(other["rails"], [])
            self.assertFalse((root / "data" / "capture.sqlite3-wal").exists())


if __name__ == "__main__":
    unittest.main()
