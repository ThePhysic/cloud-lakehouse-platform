# Warehouse, reconciliation and Power BI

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
