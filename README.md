# Cloud Lakehouse & Enterprise Data Engineering Platform

P7 follows a freight invoice from a PostgreSQL transaction through Kafka and Delta Lake to a reconciled balance. A second domain follows changes to a club membership through a dimensional warehouse to recurring revenue and retention reports. Both use the same versioned events, source controls, and rules for releasing data. All enterprise records are synthetic. A licensed public state reference supplies location and route attributes.

## Run the portable demonstration

Use Python 3.12 in a fresh virtual environment. From the repository root:

```sh
python -m pip install -r requirements.txt -r warehouse/requirements.txt
python scripts/demo.py --work .p7/demo
```

This command generates the January snapshot and subsequent changes, ingests the snapshot file and an authenticated paginated API, seals the delivery, runs dbt models and financial tests in DuckDB, queries the role-protected FastAPI application, and trains a shipment-delay classifier on the published features. Inspect `.p7/demo/demo.json` for a source-traceable invoice and an MLflow run ID. Small samples can publish valid products with an `insufficient_data` result for the model. Repeating the same seed and scale in the same directory exercises the ingestion checkpoint. Choose a separate work directory when changing either parameter.

For the live PostgreSQL-to-Kafka source, Spark/Delta workload, and native Power BI model, use the component instructions below. The Spark runtime requires Java and Maven artifacts. CDC and Airflow run in Linux containers. Power BI Desktop runs on Windows.

| Demonstration | Entry point and evidence |
|---|---|
| Real shipment events, late data and restart | [PostgreSQL, Kafka Connect and Schema Registry](sources/README.md) · [Stateful Spark and Delta](lakehouse/README.md) · [Ingestion results](reports/ingestion.md) |
| Freight invoicing, partial payments and corrections | [Warehouse experiment](warehouse/README.md) · [Measured reconciliation differences](reports/warehouse-experiment.json) · [Business semantics](docs/business-products.md) |
| Membership, billing and location reporting | [Historical dimensions and dbt](warehouse/README.md) · [Power BI report and refresh](dashboards/README.md) |
| Spark performance and physical layout | [Execution plans, measurements and correctness checks](reports/lakehouse.md) · [Storage layout measurements](reports/layout.json) |
| Governance, operational recovery and downstream ML | [Operating guide](docs/operations.md) · [Governed APIs, lineage and features](docs/business-products.md) · [Deployment validation](docs/cloud.md) |

![Power BI Desktop report showing shipment performance and receivables aging](reports/warehouse-powerbi-finance.png)

The finance page reads the pinned warehouse release. The membership page in the same Desktop project reports $12,965 monthly recurring revenue at the March close. [Native Power BI project](dashboards/Enterprise/Enterprise.pbip) · [Membership page](reports/warehouse-powerbi-memberships.png) · [Warehouse evidence](reports/warehouse.md)

[Validation matrix and measured results](reports/verification.md)

## Architecture

```mermaid
flowchart LR
    PG[(PostgreSQL)] -->|WAL| Connect[Debezium + Kafka Connect]
    Connect --> Avro[Kafka / Avro registry]
    Avro --> Bridge[Canonical events]
    Bridge --> Stream[Spark Structured Streaming]
    Extract[Snapshots / API / files] --> Raw[Immutable raw observations]
    Raw --> Stream
    Stream --> Delta[Delta Bronze / Silver / Gold]
    Delta --> UC[Governed Databricks views]
    Raw --> Glue[Glue / Parquet COPY manifest]
    Glue --> Athena[Athena verification]
    Glue --> RS[Redshift + dbt]
    Raw --> Local[Local DuckDB + dbt]
    RS --> Mart[Validated business products]
    Local --> Mart
    Delta --> Compare[Metric parity checks]
    Mart --> Compare
    Mart --> BI[Power BI]
    Mart --> API[FastAPI]
    Mart --> ML[Versioned features + MLflow]
```

The local demonstration executes PostgreSQL CDC, Kafka Connect, Spark, Delta, dbt, Airflow and analytical consumers with synthetic data. The managed path includes Terraform, AWS job definitions, a private Redshift configuration, and Databricks bundles. AWS and Databricks account execution, cloud IAM enforcement, and billed cost remain unvalidated under the local-only scope. [Architecture and ownership](docs/architecture.md) · [Cloud configuration and evidence boundaries](docs/cloud.md)

## What the measurements show

- The source integration applied 581 snapshot records and 1,184 subsequent database changes. The independent comparison matched all 1,765 canonical revisions and 1,633 current entities. [CDC results](reports/ingestion-cdc.json)
- On the seed-42 fixture, the warehouse and Spark produced the same shipment counts and outstanding balance for each of 100 invoices. A one-cent incorrect balance blocked a candidate release. The warehouse experiment retained the previous release through the failure and compared the corrected products with a clean rebuild. [Warehouse experiment](reports/warehouse-experiment.json)
- On 1.2 million generated shipment rows, a broadcast join reduced median runtime from 1.2631 to 0.7639 seconds. Event-day pruning reduced a separate query from 0.3489 to 0.2357 seconds. Each comparison used the same result digest on one two-thread Spark host. [Spark benchmark evidence](reports/lakehouse-benchmark.json)

For the **Equinox Engineer I, Data** role, start with the membership warehouse, historical plan correction, Python API, and Glue-to-Redshift deployment. For the **Shamrock Trading Corporation Data Engineer** role, start with live freight CDC, the stateful Delta pipeline, Spark plans, invoice reconciliation and the Power BI report.
