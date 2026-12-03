-- Run statements separately in the named role using its UC-compatible SQL warehouse.
-- Bind fully qualified table names as documented in access.sql.
SELECT current_user(), current_catalog(), current_schema();

-- p7-business-analysts: success. Inspect the pinned release, cutoff and freshness.
SELECT cutoff, release, published_at, shipment_count, completed, on_time
FROM IDENTIFIER(:performance_fqn) ORDER BY CAST(cutoff AS TIMESTAMP) DESC LIMIT 1;

-- p7-business-analysts: success. Verify freshness on the provisional carrier product.
SELECT carrier_id, shipment_count, delivered, late_deliveries, last_visible_at
FROM IDENTIFIER(:operations_fqn) ORDER BY last_visible_at DESC LIMIT 5;

-- p7-business-analysts: expect INSUFFICIENT_PERMISSIONS. Record the SQL statement ID.
-- p7-finance-analysts: expect a successful bounded query using the same statement.
SELECT cutoff, invoice_id, currency, outstanding_cents
FROM IDENTIFIER(:receivables_fqn) ORDER BY CAST(cutoff AS TIMESTAMP) DESC, invoice_id LIMIT 5;
