-- Row-level schema identifies versions that recorded all five grades.
-- Legacy versions remain untagged; their missing Cream/D counts are unknown.
alter table bale_versions add column if not exists grade_schema text;
alter table bale_versions add column if not exists cream_qty numeric(12, 3);
alter table bale_versions add column if not exists cream_value numeric(14, 2);
alter table bale_versions add column if not exists d_qty numeric(12, 3);
alter table bale_versions add constraint bale_versions_v2_grades_present
  check (grade_schema is distinct from 'cream_abcd_v2' or
    (cream_qty is not null and cream_value is not null and d_qty is not null));
