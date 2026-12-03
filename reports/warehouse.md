# Warehouse, reconciliation and Power BI

## December 2 verification

At warehouse revision `36c6d1a`, the seed-42 run with 100 shipments processed the January snapshot, blocked an unreconciled March credit, accepted its tombstone and matched all 12 products against a clean reconstruction. Redelivering the combined history produced the same March release, `ba9a98ef3eaa8dd71ce8f0e6698bbd4a390135fe1e096304ed6e9e2ba2323f74`. The incremental correction, full reconstruction and replay took 42.765, 35.192 and 42.996 seconds respectively on Windows with an uncontrolled operating-system cache. These single-run times include dbt tests and materialization.

Power BI Desktop 2.160.1151.0 refreshed that release. A DAX query against the running local model verified the release ID, 100 shipments, 100 invoices, $29,472.85 outstanding, $12,965 MRR, five sites and 450 operating site-days.

A second warehouse release built from the same input file as the Kafka and Delta workload passed the comparison with the new provenance checks. Warehouse `7034abe3388972e40e7cb1637e4cb8d5a4c3267f95c49ca4c7c48808b0137635` and Spark `4bb7b9077eed4130bdf4c30f76224da4` matched on the shipment aggregate and all 100 invoice balances at `2025-03-31T23:59:59.999999Z`. The shared source control digest was `d269791490af185418b51638e14ef25bf214e214fab23c953f5e5884f0427eaa`.

The warehouse then upgraded this existing landing database for canonical UTC timestamp spellings. Its new release, `bcb0446de149934d41a5a800a0fb0a3a2d0352f32123a19608bf8457084103a7`, passed the same comparison against the retained Spark export. A separate regression replayed an invoice carrying a previous UTC spelling, verified one logical event and matched the source digest of a fresh load.

## Earlier measurements

The following historical measurements and Desktop captures precede whole-day UTC controls, effective-dated site capacity and first-site acquisition attribution. A seeded history with 100 shipments and 100 memberships produced 100 invoice balances, 268 billing rows and 713 visits for the March 31, 2025 cutoff. The warehouse ran dbt 1.12.8 with dbt-duckdb 1.11.1 and DuckDB 1.4.2 on Windows. The same project passed `dbt parse --target managed` with dbt-redshift 1.11.2. The Redshift bulk loader and layout benchmark require an authorized deployment for execution evidence.

| Check | Observed result |
|---|---|
| Independent financial control | Closing receivables were 2,947,285 USD cents. An injected credit changed invoice I95 from the expected 51,286 cents to 51,285 cents and blocked the March release. January remained visible. |
| Corrections and replay | A higher-version tombstone removed the injected credit. Every row of every published CSV matched a fresh reconstruction from the combined history. A duplicate delivery produced the same release ID. |
| Historical membership | The corrected M0 plan was P2 from February 2 through the start of March 25, priced at 16,900 cents per month. The final independent MRR control was 1,296,500 USD cents. Visits and billing facts resolved the plan effective at the event. |
| Source and sink parity | The actual Spark release `69f6b1a2616545d8997a9c02d11facaa` and local warehouse agreed on all 100 invoice IDs, currencies and balances plus shipment, completed and on-time counts. Both consumed seed 42 at the March 31 close. |
| Desktop consumption | Power BI Desktop 2.160.1151.0 refreshed six imported tables. The finance report displayed $29,472.85 outstanding and 45 of 91 completed shipments arriving on time. The membership page displayed $12,965 March MRR and 85.0% retention. |

The machine-readable experiment records individual timings, adapter versions, seed, logical results and immutable release IDs. Each timing includes landing, dbt compilation and testing, reconciliation, and CSV export for a single run on local compute. Runs share the operating system cache. The synthetic fixture exercises correctness, and these numbers describe only its observed execution. [Measured trials](warehouse-experiment.json) · [Model definitions and operations](../warehouse/README.md)

Reproduce a checked comparison with current warehouse and Spark releases. Supply the directory named by the Spark publication marker's export path and the warehouse directory named by its `current.json` release ID. The comparator checks release identity, the exact cutoff, the digest of independent controls, warehouse file checksums, shipment totals and every invoice balance. Earlier exports lack the metadata for this check.

```sh
python -m warehouse.parity --warehouse-release PATH_TO_WAREHOUSE_RELEASE --spark-release PATH_TO_SPARK_EXPORT
```

The native project and its Power Query definition are versioned alongside the model. Source control excludes Desktop's local cache and user settings. Desktop refresh and the two interactive report pages were exercised locally. Hosted Power BI workspace deployment and scheduled refresh remain unvalidated. [Power BI project](../dashboards/Enterprise/Enterprise.pbip) · [Finance capture](warehouse-powerbi-finance.png) · [Membership capture](warehouse-powerbi-memberships.png)
