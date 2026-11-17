-- Luvalave line register, as found 08/11/2026. Nine settled rails.
-- Rail 04 (Mixed Rail) and Sexy shorts are deliberately absent.
BEGIN;

INSERT OR IGNORE INTO rail_register
  (branch, rail_code, rail_label, line_code, line_label, as_found_date) VALUES
 ('luvalave','R01A','Rail 01 Cat 1-2','kids_boys_trousers','Kids boys trousers','2026-11-08'),
 ('luvalave','R01A','Rail 01 Cat 1-2','kids_boys_tshirts','Kids boys T-shirts','2026-11-08'),
 ('luvalave','R01A','Rail 01 Cat 1-2','kids_boys_flannel','Kids boys Flannel','2026-11-08'),
 ('luvalave','R01A','Rail 01 Cat 1-2','kids_boys_jackets_hoodies','Kids boys jackets & hoodies','2026-11-08'),
 ('luvalave','R01B','Rail 01 Cat 3','ladies_stylish_jeans','Ladies stylish jeans','2026-11-08'),
 ('luvalave','R01B','Rail 01 Cat 3','ladies_long_jeans','Ladies long jeans','2026-11-08'),
 ('luvalave','R01B','Rail 01 Cat 3','ladies_capri_34_jeans','Ladies 3/4 capri pants & 3/4 jeans','2026-11-08'),
 ('luvalave','R02','Rail 02','ladies_34_cotton','Ladies 3/4 cotton','2026-11-08'),
 ('luvalave','R02','Rail 02','ladies_cotton_shorts','Ladies cotton shorts','2026-11-08'),
 ('luvalave','R02','Rail 02','skirts','Skirts','2026-11-08'),
 ('luvalave','R02','Rail 02','long_dress','Long dress','2026-11-08'),
 ('luvalave','R02','Rail 02','mini_dress','Mini dress','2026-11-08'),
 ('luvalave','R02','Rail 02','jumpsuit','Jumpsuit','2026-11-08'),
 ('luvalave','R02','Rail 02','nightwear','Nightwear','2026-11-08');

INSERT OR IGNORE INTO rail_register
  (branch, rail_code, rail_label, line_code, line_label, as_found_date) VALUES
 ('luvalave','R03A','Rail 03 Cat 1-3','men_tshirt_collour','Men t-shirt collour','2026-11-08'),
 ('luvalave','R03A','Rail 03 Cat 1-3','men_cotton_shirt','Men cotton shirt','2026-11-08'),
 ('luvalave','R03A','Rail 03 Cat 1-3','men_tshirt_round','Men t-shirt round','2026-11-08'),
 ('luvalave','R03A','Rail 03 Cat 1-3','men_shorts','Men shorts','2026-11-08'),
 ('luvalave','R03A','Rail 03 Cat 1-3','men_cotton_pants','Men cotton pants','2026-11-08'),
 ('luvalave','R03A','Rail 03 Cat 1-3','cargo_pants','Cargo pants','2026-11-08'),
 ('luvalave','R03B','Rail 03 Cat 4-5','men_jackets','Men Jackets','2026-11-08'),
 ('luvalave','R03B','Rail 03 Cat 4-5','reflector','Reflector','2026-11-08'),
 ('luvalave','R03B','Rail 03 Cat 4-5','men_jeans','Men Jeans','2026-11-08'),
 ('luvalave','R05','Rail 05','ladies_camouflage','Ladies camouflage','2026-11-08'),
 ('luvalave','R05','Rail 05','ladies_anorak','Ladies Anorak','2026-11-08'),
 ('luvalave','R06','Rail 06','ladies_polo_tshirt','Ladies polo t-shirt','2026-11-08'),
 ('luvalave','R06','Rail 06','ladies_tops','Ladies tops','2026-11-08'),
 ('luvalave','R07','Rail 07','kids_girls','Kids girls','2026-11-08'),
 ('luvalave','R07','Rail 07','ladies_flannels','Ladies Flannels','2026-11-08'),
 ('luvalave','R07','Rail 07','ladies_blouse','Ladies Blouse','2026-11-08'),
 ('luvalave','R07','Rail 07','blanket','Blanket','2026-11-08'),
 ('luvalave','R07','Rail 07','bed_cover','Bed cover','2026-11-08'),
 ('luvalave','R07','Rail 07','pillow_cover','Pillow cover','2026-11-08'),
 ('luvalave','R07','Rail 07','special_hanger','Special - Hanger clothes','2026-11-08'),
 ('luvalave','R07','Rail 07','special_clip','Special - Clip clothes','2026-11-08'),
 ('luvalave','TILL','Till Area','socks_new','Socks - new','2026-11-08'),
 ('luvalave','TILL','Till Area','socks_old','Socks - old','2026-11-08');

-- Owners and covers, resolved against the staff roster by name.
-- A name that does not resolve leaves NULL and is reported below.
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Koina Norave' COLLATE NOCASE),
  cover_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Erosy Kesu' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R01A';
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Erosy Kesu' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R01B';
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Amos Ababa' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R02';
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Max Aron' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R03A';
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Kesu Lufi' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R03B';
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Akone Siwako' COLLATE NOCASE),
  cover_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Emely Anno' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R05';
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Emely Anno' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R06';
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Junis Tanno' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='R07';
UPDATE rail_register SET
  owner_staff_id = (SELECT staff_id FROM staff WHERE branch='luvalave' AND full_name='Nancy Sandeka (Linda Mati)' COLLATE NOCASE)
 WHERE branch='luvalave' AND rail_code='TILL';

COMMIT;
