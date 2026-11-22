-- 22 Nov 2026: tag week 21-27 Nov = Red (five-colour cycle). Bena Road shoe shop has no men's underwear (Andrew Gumuli).
INSERT OR IGNORE INTO tag_week_calendar (week_start, week_end, colour) VALUES ('2026-11-21','2026-11-27','Red');
UPDATE rail_register SET active=0 WHERE branch='bena_road' AND rail_code='SHOE' AND line_code='mens_underwear';
