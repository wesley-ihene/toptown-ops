-- 0006_import_costs.sql
--
-- Item descriptions, and landed-cost components for imported shipments.
--
-- Wharfage, cartage, storage and customs duty are charged on a whole shipment,
-- never per item, so they are captured once on the invoice and apportioned
-- across its lines:
--
--   * wharfage, cartage, storage, other  -> spread by WEIGHT (charged on bulk)
--   * customs duty                       -> spread by VALUE  (assessed on
--                                           customs value, not kilograms)
--
-- The resulting share is divided by that line's total weight to give
-- import_cost_per_kg, which is added into unit_cost alongside the supplier
-- price. Bale GP therefore reflects true landed cost, not just invoice price.
--
-- All additive and defaulted, so existing invoices are unaffected.

-- The supplier's own wording for the item (e.g. "MIXED BALES 45Kg UNIVERSAL").
-- Item codes alone are unreadable to anyone who has not memorised them.
alter table invoice_lines add column if not exists description text;

-- Marks an imported shipment; the charge fields below only apply when true.
alter table invoices add column if not exists is_import boolean not null default false;

-- Shipment-level landed-cost components, as invoiced by the agent/carrier.
alter table invoices add column if not exists wharfage numeric(14, 2) not null default 0;
alter table invoices add column if not exists cartage numeric(14, 2) not null default 0;
alter table invoices add column if not exists storage numeric(14, 2) not null default 0;
alter table invoices add column if not exists customs_duty numeric(14, 2) not null default 0;
alter table invoices add column if not exists other_charges numeric(14, 2) not null default 0;
alter table invoices add column if not exists charges_note text;

-- Each line's apportioned share of the above, expressed per kilogram so it
-- adds directly to the supplier rate. Stored rather than recomputed so a bale
-- priced today cannot be restated by a later edit to the shipment charges.
alter table invoice_lines add column if not exists import_cost_per_kg numeric(12, 4) not null default 0;
