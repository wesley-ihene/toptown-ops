-- TAOP Bale Control schema
-- Source of truth: individual bale report versions (never overwrite originals)

create table if not exists app_profiles (
  user_id text primary key,
  email text not null unique,
  display_name text not null,
  role text not null check (role in (
    'pricing_clerk', 'supervisor', 'manager', 'accounts', 'procurement', 'administrator'
  )),
  active boolean not null default true,
  created_at timestamptz not null default now()
);

create table if not exists suppliers (
  id serial primary key,
  name text not null,
  code text not null unique,
  notes text,
  active boolean not null default true,
  created_at timestamptz not null default now()
);

create table if not exists invoices (
  id serial primary key,
  supplier_id int not null references suppliers(id),
  invoice_number text not null,
  invoice_date date not null,
  shipment_ref text,
  container_ref text,
  evidence_note text,
  created_by text,
  created_at timestamptz not null default now(),
  unique (supplier_id, invoice_number)
);

create table if not exists invoice_lines (
  id serial primary key,
  invoice_id int not null references invoices(id) on delete cascade,
  item_code text not null,
  bale_weight_kg numeric(12, 3),
  normal_price numeric(14, 4) not null,
  discounted_price numeric(14, 4) not null,
  gst_status text not null check (gst_status in ('inclusive', 'exclusive', 'exempt')),
  freight_adjustment numeric(14, 4) not null default 0,
  landed_cost_adjustment numeric(14, 4) not null default 0,
  effective_date date not null,
  unit_cost numeric(14, 4) not null,
  notes text,
  created_at timestamptz not null default now()
);
create index if not exists invoice_lines_item_code_idx on invoice_lines (item_code);
create index if not exists invoice_lines_effective_date_idx on invoice_lines (effective_date);

create table if not exists gp_policies (
  id serial primary key,
  name text not null,
  shipment_ref text,
  item_code text,
  strong_min numeric(6, 2) not null default 30,
  approved_min numeric(6, 2) not null default 25,
  review_min numeric(6, 2) not null default 20,
  special_min numeric(6, 2),
  active boolean not null default true,
  notes text,
  created_at timestamptz not null default now()
);

create table if not exists bales (
  id serial primary key,
  bale_number text not null,
  branch text not null,
  process_date date not null,
  item_code text not null,
  weight_kg numeric(12, 3) not null,
  invoice_line_id int not null references invoice_lines(id),
  quality_notes text,
  pricer_name text not null,
  photo_note text,
  status text not null default 'submitted' check (status in (
    'submitted', 'hold', 'approved', 'rejected', 'released'
  )),
  release_type text check (release_type is null or release_type in (
    'normal', 'controlled', 'bait', 'quality_exception'
  )),
  is_quality_exception boolean not null default false,
  current_version int not null default 1,
  created_by text not null,
  created_at timestamptz not null default now(),
  unique (bale_number)
);
create index if not exists bales_status_idx on bales (status);
create index if not exists bales_item_code_idx on bales (item_code);
create index if not exists bales_process_date_idx on bales (process_date);

create table if not exists bale_versions (
  id serial primary key,
  bale_id int not null references bales(id) on delete restrict,
  version int not null,
  a_qty numeric(12, 3) not null default 0,
  a_value numeric(14, 2) not null default 0,
  b_qty numeric(12, 3) not null default 0,
  b_value numeric(14, 2) not null default 0,
  c_qty numeric(12, 3) not null default 0,
  c_value numeric(14, 2) not null default 0,
  total_qty numeric(12, 3) not null,
  total_sales numeric(14, 2) not null,
  cost_total numeric(14, 2) not null,
  gp_amount numeric(14, 2) not null,
  gp_pct numeric(8, 4) not null,
  a_pct numeric(8, 4) not null default 0,
  b_pct numeric(8, 4) not null default 0,
  c_pct numeric(8, 4) not null default 0,
  suggested_decision text not null,
  decision text,
  decision_reason text,
  override_reason text,
  is_quality_exception boolean not null default false,
  submitted_by text not null,
  submitted_at timestamptz not null default now(),
  reviewed_by text,
  reviewed_at timestamptz,
  approved_by text,
  approved_at timestamptz,
  is_latest_approved boolean not null default false,
  notes text,
  unique (bale_id, version)
);
create index if not exists bale_versions_bale_id_idx on bale_versions (bale_id);
create index if not exists bale_versions_latest_approved_idx on bale_versions (is_latest_approved);

create table if not exists releases (
  id serial primary key,
  bale_id int not null references bales(id),
  version_id int not null references bale_versions(id),
  released_at timestamptz not null default now(),
  approved_by text not null,
  release_type text not null,
  quantity numeric(12, 3) not null,
  sales_value numeric(14, 2) not null,
  rail_allocation text,
  store_allocation text,
  notes text
);

create table if not exists audit_log (
  id serial primary key,
  entity_type text not null,
  entity_id text not null,
  action text not null,
  actor_user_id text,
  actor_name text,
  details text,
  created_at timestamptz not null default now()
);
create index if not exists audit_log_created_at_idx on audit_log (created_at desc);
create index if not exists audit_log_entity_idx on audit_log (entity_type, entity_id);

create table if not exists seed_meta (
  key text primary key,
  value text not null,
  updated_at timestamptz not null default now()
);
