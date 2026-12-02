-- 2 Dec 2026: Philemon Bill transferred to Luvalave (30/11); Jenny Peter named Lisah Gane owner of Bena Road Rails 1-2.
UPDATE rail_register SET owner_staff_id=(SELECT staff_id FROM staff WHERE branch='bena_road' AND full_name='Lisah Gane')
 WHERE branch='bena_road' AND rail_code IN ('R01','R02');
