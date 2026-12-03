-- Run statements separately in the named role using its UC-compatible SQL warehouse.
-- Bind fully qualified table names as documented in access.sql.
SELECT current_user(), current_catalog(), current_schema();

-- p7-business-analysts: success. Inspect the pinned release, cutoff and freshness.
SELECT cutoff, release, published_at, shipment_count, completed, on_time
FROM IDENTIFIER(:performance_fqn) ORDER BY cutoff DESC LIMIT 1;

-- p7-business-analysts: expect INSUFFICIENT_PERMISSIONS. Record the SQL statement ID.
-- p7-finance-analysts: expect a successful bounded query using the same statement.
SELECT cutoff, invoice_id, currency, outstanding_cents
FROM IDENTIFIER(:receivables_fqn) ORDER BY cutoff DESC, invoice_id LIMIT 5;
