-- 0005_invoice_quantities.sql
--
-- Invoice lines carried a cost RATE but no quantity, so nothing recorded how
-- many bales an invoice actually covers. That left three controls impossible:
--   * reconciling entered lines against the supplier's document total,
--   * detecting a short shipment (ordered vs supplied),
--   * checking that stock received into a centre matches what was invoiced.
--
-- All columns are nullable so existing invoice lines stay valid and the
-- current pricing path is unaffected.

-- Quantity ordered vs actually shipped. Source documents show both; a gap
-- between them is a short shipment and should be visible, not absorbed.
alter table invoice_lines add column if not exists quantity_ordered numeric(12, 3);
alter table invoice_lines add column if not exists quantity_supplied numeric(12, 3);

-- The extended amount printed on the supplier's document for this line, kept
-- verbatim. This is the reconciliation anchor: it is what the supplier says
-- the line cost, independent of anything the app derives from rate x weight.
alter table invoice_lines add column if not exists line_total numeric(14, 2);

-- The document total (e.g. K31,350.00 on Quality Clothing 15337). Entered
-- lines should sum to this; if they do not, something was missed or mistyped.
alter table invoices add column if not exists invoice_total numeric(14, 2);

-- Supplier's own reference for the goods, where the document carries one.
alter table invoices add column if not exists supplier_ref text;
