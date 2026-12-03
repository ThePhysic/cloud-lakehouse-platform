-- Run in Databricks SQL as catalog owner with the target catalog/schema selected.
-- Bind :catalog_name, :schema_fqn, :performance_fqn, :operations_fqn and :receivables_fqn.
-- Principals must already exist. Keep parent catalog privileges narrowly scoped.
GRANT USE CATALOG ON CATALOG IDENTIFIER(:catalog_name) TO `p7-business-analysts`;
GRANT USE SCHEMA ON SCHEMA IDENTIFIER(:schema_fqn) TO `p7-business-analysts`;
GRANT SELECT ON TABLE IDENTIFIER(:performance_fqn) TO `p7-business-analysts`;
GRANT SELECT ON TABLE IDENTIFIER(:operations_fqn) TO `p7-business-analysts`;
GRANT USE CATALOG ON CATALOG IDENTIFIER(:catalog_name) TO `p7-finance-analysts`;
GRANT USE SCHEMA ON SCHEMA IDENTIFIER(:schema_fqn) TO `p7-finance-analysts`;
GRANT SELECT ON TABLE IDENTIFIER(:receivables_fqn) TO `p7-finance-analysts`;
