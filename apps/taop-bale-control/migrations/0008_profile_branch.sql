-- 0008_profile_branch.sql
--
-- Which shop a member of staff works at, so the Pricer dropdown on the bale
-- form can show only the people who actually work there. Previously the shop
-- was only implied by text inside the display name ("Kerry Iki (Lae Malaita)"),
-- which is unusable for filtering.
--
-- NULL means "appears at every shop" — the right behaviour for the
-- administrator and the operations manager, and for a supervisor who covers
-- more than one shop (e.g. Bena Road / Luvalave).

alter table app_profiles add column if not exists branch text;

create index if not exists app_profiles_branch_idx on app_profiles (branch);
