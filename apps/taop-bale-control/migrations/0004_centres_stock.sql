-- 0004_centres_stock.sql
--
-- Inventory centres, a real shop registry, and the stock layer that sits IN
-- FRONT of bale pricing.
--
-- Flow:
--   1. Accounts registers a supplier invoice and allocates it to a CENTRE.
--   2. Accounts/Procurement receive STOCK UNITS into that centre (one row per
--      physical bale bought), costed from the invoice line.
--   3. Accounts/Procurement TRANSFER units centre -> shop, capturing the
--      inland freight actually incurred on that movement.
--   4. A pricing clerk prices a unit that has landed at their shop; the
--      resulting `bales` row links back via bales.stock_unit_id.
--
-- Deliberately additive: nothing in the existing bale / pricing / approval /
-- release path is altered, so this migration cannot break the live workflow.
-- Every new column is nullable or defaulted for the same reason.

create table if not exists centres (
  id serial primary key,
  name text not null,
  code text not null,
  notes text,
  active boolean not null default true,
  created_at timestamptz not null default now(),
  unique (code)
);

create table if not exists branches (
  id serial primary key,
  name text not null,
  slug text not null,
  centre_id int not null references centres(id),
  active boolean not null default true,
  created_at timestamptz not null default now(),
  unique (name),
  unique (slug)
);

-- Two centres per management direction (7 Aug 2026).
insert into centres (name, code, notes)
values
  ('Port Moresby Centre', 'POM',
   'Serves Waigani and future Port Moresby shops'),
  ('Lae Centre', 'LAE',
   'Serves Lae and Goroka shops, and future Madang shops')
on conflict (code) do nothing;

-- Shop registry. `name` matches the existing bales.branch text exactly (en
-- dash, not hyphen) so old rows join cleanly. `slug` matches the toptown-ops
-- structured-records branch slugs, which is what the CEO dashboards key on.
insert into branches (name, slug, centre_id)
select v.name, v.slug, c.id
from (values
  ('POM – Waigani',        'waigani',        'POM'),
  ('Lae – Malaita Street', 'lae_malaita',    'LAE'),
  ('Lae – 5th Street',     'lae_5th_street', 'LAE'),
  ('Goroka – Bena Road',   'bena_road',      'LAE'),
  ('Goroka – Luvalave',    'luvalave',       'LAE')
) as v(name, slug, centre_code)
join centres c on c.code = v.centre_code
on conflict (name) do nothing;

-- Supplier invoices are allocated to a centre, not a shop.
alter table invoices add column if not exists centre_id int references centres(id);

-- One row per physical bale purchased. Cost comes from the invoice line;
-- freight_per_kg accumulates what it cost to move this unit to its shop.
create table if not exists stock_units (
  id serial primary key,
  unit_number text not null,
  invoice_line_id int not null references invoice_lines(id),
  centre_id int not null references centres(id),
  branch_id int references branches(id),
  weight_kg numeric(12, 3) not null,
  freight_per_kg numeric(12, 4) not null default 0,
  status text not null default 'at_centre' check (status in (
    'at_centre', 'in_transit', 'at_shop', 'consumed', 'written_off'
  )),
  received_by text not null,
  received_at timestamptz not null default now(),
  notes text,
  unique (unit_number)
);

-- Movement ledger. Freight recorded here is the truth; stock_units.freight_per_kg
-- is the running total carried onto the bale so GP maths stays a single lookup.
create table if not exists stock_transfers (
  id serial primary key,
  stock_unit_id int not null references stock_units(id),
  from_centre_id int not null references centres(id),
  to_branch_id int not null references branches(id),
  freight_amount numeric(14, 2) not null default 0,
  freight_per_kg numeric(12, 4) not null default 0,
  reference text,
  notes text,
  transferred_by text not null,
  transferred_at timestamptz not null default now()
);

-- Link a priced bale back to the physical unit it came from. Nullable: bales
-- created before this migration (and any manual entry) simply have no unit.
alter table bales add column if not exists stock_unit_id int references stock_units(id);

-- Freight per kg snapshotted onto the bale at pricing time, so a later
-- transfer correction can never silently restate an approved bale's GP.
alter table bales add column if not exists freight_per_kg numeric(12, 4) not null default 0;

create index if not exists idx_stock_units_centre on stock_units (centre_id, status);
create index if not exists idx_stock_units_branch on stock_units (branch_id, status);
create index if not exists idx_stock_units_line on stock_units (invoice_line_id);
create index if not exists idx_stock_transfers_unit on stock_transfers (stock_unit_id);
create index if not exists idx_invoices_centre on invoices (centre_id);

-- A stock unit can be priced into at most one bale.
create unique index if not exists idx_bales_stock_unit
  on bales (stock_unit_id) where stock_unit_id is not null;
