-- Luvalave register changes, 13/11/2026 (Wesley Ihene).
-- 1. R04 Mixed rail added: temporary holding rail, must be cleared to 0 by close. Owner: supervisor.
-- 2. R08 Clearance rail added: K1 bundles (counted per bundle) and K1 singles (counted per piece).
-- 3. R07 Special rail lines retired (special rail = clearance rail, now R08).
-- 4. TILL owner changed to the supervisor.
BEGIN;

INSERT OR IGNORE INTO rail_register
  (branch, rail_code, rail_label, line_code, line_label, as_found_date) VALUES
 ('luvalave','R04','Rail 04 Mixed','items_left_at_close','Items left at close (target 0)','2026-11-13'),
 ('luvalave','R08','Rail 08 Clearance','k1_bundles','K1 bundles (count per bundle)','2026-11-13'),
 ('luvalave','R08','Rail 08 Clearance','k1_singles','K1 singles (count per piece)','2026-11-13');

UPDATE rail_register SET active = 0
 WHERE branch='luvalave' AND rail_code='R07' AND line_code IN ('special_hanger','special_clip');

UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Lisah Gane' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code IN ('R04','TILL');

UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Akone Siwako' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R08';

COMMIT;
