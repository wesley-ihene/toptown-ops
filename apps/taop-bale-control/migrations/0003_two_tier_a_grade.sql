-- Two-tier A Grade pricing (management direction, 26 July 2026):
-- A Grade items that are colour-faded, old-fashion, oversized or slow-moving
-- sell at the reduced A price (e.g. K8) instead of full A price (e.g. K12).
-- They remain A Grade. The shop reports the split; a_reduced_* is the subset
-- of a_qty / a_value sold at the reduced price.
alter table bale_versions add column if not exists a_reduced_qty numeric(12, 3) not null default 0;
alter table bale_versions add column if not exists a_reduced_value numeric(14, 2) not null default 0;
