-- Malaita Street mixed rail added 15/11/2026 (Wesley Ihene).
-- Temporary holding rail: stock from the pricing room lands here, owners collect, cleared to 0 by close.
BEGIN;
INSERT OR IGNORE INTO rail_register
  (branch, rail_code, rail_label, line_code, line_label, as_found_date) VALUES
 ('lae_malaita','MIX','Mixed Rail','items_left_at_close','Items left at close (target 0)','2026-11-15');
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='lae_malaita' AND full_name='Renate Norman' COLLATE NOCASE)
 WHERE branch='lae_malaita' AND rail_code='MIX';
COMMIT;
