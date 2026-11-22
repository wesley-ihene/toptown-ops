-- 22 Nov 2026: Bena Road Rail 01 carries kids jogging pants; line missing from 006 (Philemon Bill's 21/11 count).
INSERT OR IGNORE INTO rail_register (branch, rail_code, rail_label, line_code, line_label, as_found_date, owner_staff_id)
SELECT 'bena_road','R01','Rail 01 Kids boys','kids_jogging_pants','Kids jogging pants','2026-11-22', owner_staff_id
FROM rail_register WHERE branch='bena_road' AND rail_code='R01' LIMIT 1;
