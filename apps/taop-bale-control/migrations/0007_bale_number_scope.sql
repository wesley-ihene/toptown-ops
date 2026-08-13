-- 0007_bale_number_scope.sql
--
-- Bale numbers are a DAILY SEQUENCE PER BRANCH: bale 02 at Malaita Street today,
-- bale 02 at 5th Street today, and bale 02 at Malaita tomorrow are three
-- different bales. The original schema declared `unique (bale_number)`, which
-- made the number globally unique for all time — so the second branch to use
-- "02", ever, was rejected with a duplicate-key error.
--
-- Scope the uniqueness to branch + process date + number, which is what the
-- number actually means. This is strictly looser overall, so it cannot fail on
-- existing rows.

alter table bales drop constraint if exists bales_bale_number_key;

create unique index if not exists bales_branch_date_number_key
  on bales (branch, process_date, bale_number);
