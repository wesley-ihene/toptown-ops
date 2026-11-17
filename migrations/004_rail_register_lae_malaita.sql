-- Malaita Street rail register, effective 13/11/2026 (Renate Norman's map, supplied 14/11).
-- 23 rails + Shoe Shop + Clearance. Mixed rail not yet named by the branch.
BEGIN;

INSERT OR IGNORE INTO rail_register
  (branch, rail_code, rail_label, line_code, line_label, as_found_date) VALUES
 ('lae_malaita','R01','Rail 01 Reflector','reflector','Reflector','2026-11-13'),
 ('lae_malaita','R02','Rail 02 Camouflage / Socks','camouflage','Camouflage','2026-11-13'),
 ('lae_malaita','R02','Rail 02 Camouflage / Socks','socks','Socks','2026-11-13'),
 ('lae_malaita','R02','Rail 02 Camouflage / Socks','overall','Overall','2026-11-13'),
 ('lae_malaita','R03','Rail 03 Men''s Shorts','short_trousers','Short trousers','2026-11-13'),
 ('lae_malaita','R03','Rail 03 Men''s Shorts','shorts_jeans','Shorts jeans','2026-11-13'),
 ('lae_malaita','R03','Rail 03 Men''s Shorts','cargo_shorts','Cargo shorts','2026-11-13'),
 ('lae_malaita','R04','Rail 04 Kids Boys','kids_boys_shorts','Kids boys shorts','2026-11-13'),
 ('lae_malaita','R04','Rail 04 Kids Boys','kids_boys_pants','Kids boys pants','2026-11-13'),
 ('lae_malaita','R04','Rail 04 Kids Boys','kids_boys_tshirt','Kids boys T-shirt','2026-11-13'),
 ('lae_malaita','R05','Rail 05 Towel / HHR small pcs','towels','Towels','2026-11-13'),
 ('lae_malaita','R05','Rail 05 Towel / HHR small pcs','hhr_small','HHR small pieces','2026-11-13'),
 ('lae_malaita','R06','Rail 06 Kids Girls & Baby Hanger','kids_girls_hanger','Kids girls hanger','2026-11-13'),
 ('lae_malaita','R06','Rail 06 Kids Girls & Baby Hanger','baby_hanger','Baby hanger','2026-11-13'),
 ('lae_malaita','R07','Rail 07 Sportswear / Beachwear','sportswear','Sportswear','2026-11-13'),
 ('lae_malaita','R07','Rail 07 Sportswear / Beachwear','beachwear','Beachwear','2026-11-13'),
 ('lae_malaita','R07','Rail 07 Sportswear / Beachwear','swimming_costume','Swimming costumes','2026-11-13'),
 ('lae_malaita','R08','Rail 08 Men''s Jeans','mens_jeans','Men''s jeans','2026-11-13'),
 ('lae_malaita','R09','Rail 09 Men''s T-shirt Collar','mens_collar','Men''s collar T-shirt','2026-11-13'),
 ('lae_malaita','R09','Rail 09 Men''s T-shirt Collar','mens_button','Men''s button shirt','2026-11-13'),
 ('lae_malaita','R10','Rail 10 Men''s T-Shirt RN','mens_tshirt_rn','Men''s round neck T-shirt','2026-11-13'),
 ('lae_malaita','R11','Rail 11 Beddings / HHR','beddings','Beddings','2026-11-13'),
 ('lae_malaita','R11','Rail 11 Beddings / HHR','table_cloth','Table cloth','2026-11-13'),
 ('lae_malaita','R11','Rail 11 Beddings / HHR','hhr','HHR','2026-11-13'),
 ('lae_malaita','R12','Rail 12 Ladies Dresses','ladies_dresses','Ladies dresses','2026-11-13'),
 ('lae_malaita','R13','Rail 13 Ladies Skinny & 3/4 Jeans','ladies_skinny_jeans','Ladies skinny jeans','2026-11-13'),
 ('lae_malaita','R13','Rail 13 Ladies Skinny & 3/4 Jeans','ladies_34_jeans','Ladies 3/4 jeans','2026-11-13'),
 ('lae_malaita','R14','Rail 14 Jackets','jackets','Jackets','2026-11-13'),
 ('lae_malaita','R14','Rail 14 Jackets','mens_flannel','Men''s flannel shirts','2026-11-13'),
 ('lae_malaita','R15','Rail 15 Kids Girls Clip','kids_girls_clip','Kids girls clip items','2026-11-13'),
 ('lae_malaita','R16','Rail 16 Ladies Top, Silk Blouse, Singlet','ladies_tops','Ladies tops','2026-11-13'),
 ('lae_malaita','R16','Rail 16 Ladies Top, Silk Blouse, Singlet','silk_blouse','Silk blouse','2026-11-13'),
 ('lae_malaita','R16','Rail 16 Ladies Top, Silk Blouse, Singlet','singlet','Singlet','2026-11-13'),
 ('lae_malaita','R17','Rail 17 Ladies T-Shirt Mix','ladies_tshirt_mix','Ladies T-shirt mix','2026-11-13'),
 ('lae_malaita','R18','Rail 18 Ladies Skirt','ladies_skirt','Ladies skirt','2026-11-13'),
 ('lae_malaita','R19','Rail 19 Ladies Shorts','ladies_shorts','Ladies shorts','2026-11-13'),
 ('lae_malaita','R20','Rail 20 Leggings','leggings','Leggings','2026-11-13'),
 ('lae_malaita','R21','Rail 21 Men''s Cotton Pants','mens_cotton_pants','Men''s cotton pants','2026-11-13'),
 ('lae_malaita','R22','Rail 22 Ladies Cotton & Capri Pants','ladies_cotton_pants','Ladies cotton pants','2026-11-13'),
 ('lae_malaita','R22','Rail 22 Ladies Cotton & Capri Pants','ladies_capri_pants','Ladies capri pants','2026-11-13'),
 ('lae_malaita','R23','Rail 23 Ladies Bra / Underwear','ladies_bra','Ladies bra','2026-11-13'),
 ('lae_malaita','R23','Rail 23 Ladies Bra / Underwear','ladies_underwear','Ladies underwear','2026-11-13'),
 ('lae_malaita','SHOE','Shoe Shop','shoes','Shoes','2026-11-13'),
 ('lae_malaita','CLR','Clearance','bundles','Bundles (count per bundle)','2026-11-13'),
 ('lae_malaita','CLR','Clearance','k1_singles','K1 singles (count per piece)','2026-11-13');

CREATE TEMP TABLE m (rail_code TEXT, owner TEXT, cover TEXT);
INSERT INTO m VALUES
 ('R01','Raymond Koyem','Andrew Dick'),   ('R02','Andrew Dick','Raymond Koyem'),
 ('R03','Erone Bana','Samson Billy'),     ('R04','Samson Billy','Erone Bana'),
 ('R05','Julie Yorkie','Worthy Pokeap'),  ('R06','Julie Kere','Jerry Kell'),
 ('R07','Erone Bana','Samson Billy'),     ('R08','Matthew Manu','Abilen Yawano'),
 ('R09','Abilen Yawano','Matthew Manu'),  ('R10','Amos Waizepo','Worthy Pokeap'),
 ('R11','Worthy Pokeap','Amos Waizepo'),  ('R12','Inah Kakimo','Jesina Poknga'),
 ('R13','Jesina Poknga','Tabitha Lonobin'),('R14','Kerry Iki','Jerry Kell'),
 ('R15','Jerry Kell','Kerry Iki'),        ('R16','Shandy Essau','Anita Tangoi'),
 ('R17','Shandy Essau','Anita Tangoi'),   ('R18','Movzii Tuwasa','Braziel Mania'),
 ('R19','Anita Tangoi','Medlyn Mathias'), ('R20','Inah Kakimo','Jesina Poknga'),
 ('R21','Braziel Mania','Movzii Tuwasa'), ('R22','Medlyn Mathias','Anita Tangoi'),
 ('R23','Tabitha Lonobin','Julie Yorkie'),('SHOE','Hendry Ambiu','Andrew Dick'),
 ('CLR','Nathan Moti','Raymond Koyem');

UPDATE rail_register SET
  owner_staff_id = (SELECT s.staff_id FROM staff s JOIN m ON m.rail_code = rail_register.rail_code
                    WHERE s.branch='lae_malaita' AND s.full_name = m.owner COLLATE NOCASE),
  cover_staff_id = (SELECT s.staff_id FROM staff s JOIN m ON m.rail_code = rail_register.rail_code
                    WHERE s.branch='lae_malaita' AND s.full_name = m.cover COLLATE NOCASE)
 WHERE branch='lae_malaita';

DROP TABLE m;
COMMIT;
