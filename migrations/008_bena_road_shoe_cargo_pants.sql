-- 22 Nov 2026: Bena Road shoe shop sells cargo pants; line missing from 006 (reported by Herish Waizepa).
INSERT OR IGNORE INTO rail_register (branch, rail_code, rail_label, line_code, line_label, as_found_date, owner_staff_id)
SELECT 'bena_road','SHOE','Shoe shop','cargo_pants','Cargo pants','2026-11-22', owner_staff_id
FROM rail_register WHERE branch='bena_road' AND rail_code='SHOE' LIMIT 1;
