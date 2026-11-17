-- Bena Road rail register, as confirmed by Jenny Peter (Acting Supervisor) 16/11/2026
-- Mixed rail R25 owned by the supervisor (Management 16/11). Shoe shop has its own clearance rail SCLR (separate room).
-- DRAFT for review. Run from ~/.openclaw/workspace/toptown-ops after backup:
--   sqlite3 data/capture.sqlite3 < migrations/<NNN>_rail_register_bena_road.sql
-- Before running: check every owner name below matches staff.full_name exactly:
--   SELECT staff_id, full_name FROM staff WHERE branch='bena_road' ORDER BY full_name;
BEGIN;
INSERT OR IGNORE INTO rail_register
  (branch, rail_code, rail_label, line_code, line_label, as_found_date) VALUES
 ('bena_road','R01','Rail 01 Kids boys','kids_jeans','Kids jeans','2026-11-16'),
 ('bena_road','R01','Rail 01 Kids boys','kids_shorts','Kids shorts','2026-11-16'),
 ('bena_road','R01','Rail 01 Kids boys','underwear','Underwear','2026-11-16'),
 ('bena_road','R01','Rail 01 Kids boys','socks','Socks (count per pair)','2026-11-16'),
 ('bena_road','R01','Rail 01 Kids boys','polo_shorts','Polo shorts','2026-11-16'),
 ('bena_road','R01','Rail 01 Kids boys','beach_wear','Beach wear','2026-11-16'),
 ('bena_road','R01','Rail 01 Kids boys','cargo_pants','Cargo pants','2026-11-16'),
 ('bena_road','R02','Rail 02 Kids boys','tshirt_round_neck','Kids T-shirt round neck','2026-11-16'),
 ('bena_road','R02','Rail 02 Kids boys','tshirt_collar','Kids T-shirt collar','2026-11-16'),
 ('bena_road','R02','Rail 02 Kids boys','button_shirt','Kids button shirt','2026-11-16'),
 ('bena_road','R02','Rail 02 Kids boys','hoodie','Kids hoodie','2026-11-16'),
 ('bena_road','R02','Rail 02 Kids boys','sweater','Kids sweater','2026-11-16'),
 ('bena_road','R02','Rail 02 Kids boys','jacket_hood','Kids jacket with hood','2026-11-16'),
 ('bena_road','R02','Rail 02 Kids boys','jacket_no_hood','Kids jacket without hood','2026-11-16'),
 ('bena_road','R03','Rail 03 Ladies & bedding','sexy_shorts','Sexy shorts','2026-11-16'),
 ('bena_road','R03','Rail 03 Ladies & bedding','singlet','Ladies singlet','2026-11-16'),
 ('bena_road','R03','Rail 03 Ladies & bedding','aprons','Aprons','2026-11-16'),
 ('bena_road','R03','Rail 03 Ladies & bedding','pillow_case','Pillow case','2026-11-16'),
 ('bena_road','R04','Rail 04 Bedding','blanket','Blanket','2026-11-16'),
 ('bena_road','R04','Rail 04 Bedding','bedsheets','Bedsheets','2026-11-16'),
 ('bena_road','R05','Rail 05 Ladies dress','ladies_dress','Ladies dress','2026-11-16'),
 ('bena_road','R06','Rail 06 Ladies shirts','long_sleeves_blouses','Ladies long sleeves & blouses','2026-11-16'),
 ('bena_road','R06','Rail 06 Ladies shirts','button_shirts','Ladies button shirts','2026-11-16'),
 ('bena_road','R07','Rail 07 Ladies shirts','tie_shirts','Ladies tie shirts','2026-11-16'),
 ('bena_road','R07','Rail 07 Ladies shirts','collar_shirts','Ladies collar shirts','2026-11-16'),
 ('bena_road','R08','Rail 08-09 Ladies 3/4 jeans','ladies_34_jeans','Ladies 3/4 jeans','2026-11-16'),
 ('bena_road','R10','Rail 09-11 Ladies jeans pants','ladies_jeans_pants','Ladies jeans pants','2026-11-16'),
 ('bena_road','R11','Rail 11 Beach wear & polo','beach_wear','Beach wear','2026-11-16'),
 ('bena_road','R11','Rail 11 Beach wear & polo','polo_shorts','Polo shorts','2026-11-16'),
 ('bena_road','R12','Rail 12 Men''s shorts','mens_shorts','Men''s shorts','2026-11-16'),
 ('bena_road','R13','Rail 13 Men''s cotton pants','mens_cotton_pants','Men''s cotton pants','2026-11-16'),
 ('bena_road','R14','Rail 14 Men''s cotton pants','mens_cotton_pants','Men''s cotton pants','2026-11-16'),
 ('bena_road','R15','Rail 15 Men''s jeans','mens_jeans','Men''s jeans','2026-11-16'),
 ('bena_road','R16','Rail 16 Yakka trousers','yakka_trousers','Yakka trousers','2026-11-16'),
 ('bena_road','R17','Rail 17 Ladies pants & shorts','leggings','Leggings','2026-11-16'),
 ('bena_road','R17','Rail 17 Ladies pants & shorts','jogging_pants','Ladies jogging pants','2026-11-16'),
 ('bena_road','R17','Rail 17 Ladies pants & shorts','ladies_shorts','Ladies shorts','2026-11-16'),
 ('bena_road','R17','Rail 17 Ladies pants & shorts','army_pants','Ladies army pants','2026-11-16'),
 ('bena_road','R18','Rail 18 Cotton pants, capri & nightwear','cotton_pants','Ladies cotton pants','2026-11-16'),
 ('bena_road','R18','Rail 18 Cotton pants, capri & nightwear','cotton_capri','Ladies cotton capri','2026-11-16'),
 ('bena_road','R18','Rail 18 Cotton pants, capri & nightwear','nightwear','Nightwear','2026-11-16'),
 ('bena_road','R19','Rail 19 Skirts','skirts','Ladies skirts','2026-11-16'),
 ('bena_road','R20','Rail 20 Skirts','skirts','Ladies skirts','2026-11-16'),
 ('bena_road','R21','Rail 21 Bra & underwear','bra','Bra','2026-11-16'),
 ('bena_road','R21','Rail 21 Bra & underwear','underwear','Ladies underwear','2026-11-16'),
 ('bena_road','R22','Rail 22 Men''s T-shirt collars','tshirt_collar','Men''s T-shirt collars','2026-11-16'),
 ('bena_road','R23','Rail 23 Men''s shirts','tshirt_round_neck','Men''s T-shirt round neck','2026-11-16'),
 ('bena_road','R23','Rail 23 Men''s shirts','button_shirts','Men''s button shirts','2026-11-16'),
 ('bena_road','R23','Rail 23 Men''s shirts','army_shirts','Army shirts','2026-11-16'),
 ('bena_road','R23','Rail 23 Men''s shirts','yakka_shirts','Yakka shirts','2026-11-16'),
 ('bena_road','R24','Rail 24 Cream','jeans','Cream jeans','2026-11-16'),
 ('bena_road','R24','Rail 24 Cream','cotton_long_pants','Cream men''s cotton long pants','2026-11-16'),
 ('bena_road','R24','Rail 24 Cream','army_trousers','Army trousers','2026-11-16'),
 ('bena_road','R24','Rail 24 Cream','yakka_trousers','Yakka trousers','2026-11-16'),
 ('bena_road','R24','Rail 24 Cream','cargo_pants','Men''s cargo pants','2026-11-16'),
 ('bena_road','R24','Rail 24 Cream','cold_shirts','Cold shirts','2026-11-16'),
 ('bena_road','R25','Rail 25 Mixed rail','left_at_close','Items left at close (target 0)','2026-11-16'),
 ('bena_road','R26','Rail 26 Clearance','k1_bundles','K1 bundles (count per bundle)','2026-11-16'),
 ('bena_road','R26','Rail 26 Clearance','k1_singles','K1 singles (count per piece)','2026-11-16'),
 ('bena_road','R26','Rail 26 Clearance','k2_bags','K2 bags (count per bag)','2026-11-16'),
 ('bena_road','R27','Rail 27 Kids girls clip','sexy_shorts','Sexy shorts','2026-11-16'),
 ('bena_road','R27','Rail 27 Kids girls clip','sportswear','Sportswear','2026-11-16'),
 ('bena_road','R27','Rail 27 Kids girls clip','track_suits','Track suits','2026-11-16'),
 ('bena_road','R27','Rail 27 Kids girls clip','kids_girls_jeans','Kids girls jeans','2026-11-16'),
 ('bena_road','R27','Rail 27 Kids girls clip','tights','Tights','2026-11-16'),
 ('bena_road','R28','Rail 28 Kids girls clip & hanger','tshirts','T-shirts','2026-11-16'),
 ('bena_road','R28','Rail 28 Kids girls clip & hanger','hand_cut_shirts','Hand cut shirts','2026-11-16'),
 ('bena_road','R28','Rail 28 Kids girls clip & hanger','singlet','Kids girls singlet','2026-11-16'),
 ('bena_road','R28','Rail 28 Kids girls clip & hanger','sleeves_blouse','Sleeves blouse','2026-11-16'),
 ('bena_road','R28','Rail 28 Kids girls clip & hanger','collar_shirts','Collar shirts','2026-11-16'),
 ('bena_road','R28','Rail 28 Kids girls clip & hanger','button_shirts','Button shirts','2026-11-16'),
 ('bena_road','R28','Rail 28 Kids girls clip & hanger','dresses','Dresses','2026-11-16'),
 ('bena_road','R28','Rail 28 Kids girls clip & hanger','kids_girls_skirt','Kids girls skirt','2026-11-16'),
 ('bena_road','R29','Rail 29 Kids girls hanger','coat','Coat','2026-11-16'),
 ('bena_road','R29','Rail 29 Kids girls hanger','over_head','Over head','2026-11-16'),
 ('bena_road','R29','Rail 29 Kids girls hanger','jump_suits','Jump suits','2026-11-16'),
 ('bena_road','R29','Rail 29 Kids girls hanger','long_hand_shirts','Long hand shirts','2026-11-16'),
 ('bena_road','R30','Rail 30 Reflectors & jackets','reflector_jacket_hood','Reflector jacket with hood','2026-11-16'),
 ('bena_road','R30','Rail 30 Reflectors & jackets','reflector_jacket_no_hood','Reflector jacket without hood','2026-11-16'),
 ('bena_road','R30','Rail 30 Reflectors & jackets','reflector_vests','Reflector vests','2026-11-16'),
 ('bena_road','R30','Rail 30 Reflectors & jackets','reflector_round_neck','Reflector round neck','2026-11-16'),
 ('bena_road','R30','Rail 30 Reflectors & jackets','reflector_collar','Reflector collar shirts','2026-11-16'),
 ('bena_road','R30','Rail 30 Reflectors & jackets','zipper_no_hood','Zipper jacket without hood','2026-11-16'),
 ('bena_road','R31','Rail 31 Zipper jackets','zipper_hood','Zipper jacket with hood','2026-11-16'),
 ('bena_road','R31','Rail 31 Zipper jackets','zipper_no_hood','Zipper jacket without hood','2026-11-16'),
 ('bena_road','R32','Rail 32 Puffer & zipper jackets','puffer_no_hood','Puffer jacket without hood','2026-11-16'),
 ('bena_road','R32','Rail 32 Puffer & zipper jackets','puffer_hood','Puffer jacket with hood','2026-11-16'),
 ('bena_road','R32','Rail 32 Puffer & zipper jackets','zipper_no_hood','Zipper jacket without hood','2026-11-16'),
 ('bena_road','R32','Rail 32 Puffer & zipper jackets','zipper_hood','Zipper jacket with hood','2026-11-16'),
 ('bena_road','R33','Rail 33 Long dress','long_dress','Ladies long dress','2026-11-16'),
 ('bena_road','R34','Rail 34 Short dress, jump suits & jackets','short_dress','Ladies short dress','2026-11-16'),
 ('bena_road','R34','Rail 34 Short dress, jump suits & jackets','jump_suits','Jump suits','2026-11-16'),
 ('bena_road','R34','Rail 34 Short dress, jump suits & jackets','jacket_hood','Jacket with hood','2026-11-16'),
 ('bena_road','R34','Rail 34 Short dress, jump suits & jackets','jacket_no_hood','Jacket without hood','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','shoes','Shoes (count per pair)','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','sandals','Sandals (count per pair)','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','belts','Belts','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','pillow_cases','Pillow cases','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','socks','Socks (count per pair)','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','mens_cotton_pants','Men''s cotton pants','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','mens_shorts','Men''s shorts','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','tshirts','T-shirts','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','collar_shirts','Collar shirts','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','sportswear','Sportswear','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','beach_wear','Beach wear','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','sexy_shorts','Sexy shorts','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','skirts','Skirts','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','ladies_34','Ladies 3/4','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','kids_shirts','Kids shirts','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','jackets','Jackets','2026-11-16'),
 ('bena_road','SHOE','Shoe shop','mens_underwear','Men''s underwear','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','sandals','Sandals (count per pair)','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','shoes','Shoes (count per pair)','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','slippers','Slippers (count per pair)','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','belts','Belts','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','caps','Caps','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','ladies_bags','Ladies bags','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','tea_towels','Tea towels','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','dolls','Dolls','2026-11-16'),
 ('bena_road','SCLR','Shoe shop clearance','bigger_sizes','Bigger sizes (men''s clothing)','2026-11-16');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Amos Nobert' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R17','R18');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Andrew Gumuli' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('SHOE','SCLR');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Anisi Johoro' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R13','R14','R15','R16');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Bilison Yomba' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R06','R07');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Isaac Raymond' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R22','R23','R24');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Jayson Bill' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R26');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Lona Apgopie' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R03','R04','R05');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Otto Simon' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R30','R31','R32');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Philemon Bill' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R01','R02');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Reynold John' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R27','R28','R29');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Ruben Gumulihe' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R33','R34');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Tracey Dominic' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R19','R20','R21');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Wani Mimio' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R08','R10','R11','R12');
UPDATE rail_register SET owner_staff_id =
 (SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Jenny Peter' COLLATE NOCASE)
 WHERE branch='bena_road' AND rail_code IN ('R25');
COMMIT;
