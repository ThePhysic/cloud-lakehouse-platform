# Cloud Lakehouse Platform

[![Platform verification](https://github.com/ThePhysic/cloud-lakehouse-platform/actions/workflows/verify.yml/badge.svg)](https://github.com/ThePhysic/cloud-lakehouse-platform/actions/workflows/verify.yml)
[![Evidence explorer deployment](https://github.com/ThePhysic/cloud-lakehouse-platform/actions/workflows/pages.yml/badge.svg)](https://github.com/ThePhysic/cloud-lakehouse-platform/actions/workflows/pages.yml)
[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB)](requirements-ci.lock)
[![Spark 4.0.1](https://img.shields.io/badge/Spark-4.0.1-E25A1C)](lakehouse/requirements-ci.lock)
[![Delta Lake 4.0.1](https://img.shields.io/badge/Delta%20Lake-4.0.1-006BB6)](lakehouse/requirements-ci.lock)
[![dbt Core](https://img.shields.io/badge/dbt%20Core-1.12.8-FF694B)](warehouse/requirements.txt)

**One cent stopped the freight close.** A synthetic credit lowered invoice I95's balance from 51,286 to 51,285 cents. Independent source controls rejected the candidate and January remained visible. A correction reconciled March, with all 12 warehouse products matching a clean rebuild and a duplicate replay.

**[Open the interactive evidence explorer](https://thephysic.github.io/cloud-lakehouse-platform/)** · [Run the portable demo](#quick-start) · [Technical evidence](reports/verification.md)

| Engineering check | Recorded result |
|---|---|
| Cross-engine parity | Spark/Delta and dbt/DuckDB matched **100 invoice balances** and the shipment aggregate using the same UTC cutoff and source controls. [Parity and release IDs](reports/warehouse.md) |
| Source reconstruction | **1,765 revisions** passed from PostgreSQL through Debezium and Kafka. All **1,633 current entities** matched the source. A separate repair recovered three missing revisions despite a duplicate payment. [CDC and repair](reports/ingestion.md) |
| Recovery and late data | A separate eight-shipment experiment caught up **19.234 seconds** after restart. Two events missed the provisional watermark. Silver retained the valid correction and the failed financial candidate stayed unpublished. [Recovery record](reports/lakehouse-recovery.json) |
| Governed consumption | A finance caller received HTTP **200** and six contributing revisions for example invoice I0. An analyst requesting the finance endpoint received **403**. [Portable run](reports/consumer-demo.json) |

## Data products

| Product | What it answers |
|---|---|
| Freight | Which carriers delivered on time? The March fixture recorded **45 of 91 completed deliveries** on time, out of 100 shipments. |
| Receivables | What is outstanding after allocations and signed adjustments? The reconciled close reported **$29,472.85** across 100 invoices, with aging and source event drill-through. |
| Memberships | How did active memberships, churn, retention, and revenue change? The March close reported **$12,965 MRR**. A backdated plan correction updated the dimension used by historical visits and billing. |
| Locations | How does daily visit volume compare with historically effective site capacity? The verified sample covers **five sites and 450 operating site-days**. |

The captures below show the existing Power BI Desktop report. A subsequent native refresh also verified the corrected warehouse release. All business data is synthetic. [Metric definitions](docs/business-products.md) · [Power BI project and refresh](dashboards/README.md) · [Desktop validation](reports/warehouse.md)

<table>
<tr>
<td width="50%"><b>Freight and finance</b><br><a href="reports/warehouse-powerbi-finance.png"><img src="reports/warehouse-powerbi-finance.png" alt="Power BI Desktop freight performance and receivables aging report"></a></td>
<td width="50%"><b>Memberships and locations</b><br><a href="reports/warehouse-powerbi-memberships.png"><img src="reports/warehouse-powerbi-memberships.png" alt="Power BI Desktop membership revenue, retention, and site utilization report"></a></td>
</tr>
</table>

## Performance evidence

![Spark benchmark. Broadcast join 1.2631 to 0.7639 seconds and 8,392,240 to 576 shuffle bytes. Day pruning 0.3489 to 0.2357 seconds and 7,688,629 to 358,579 selected file bytes.](reports/spark-performance.png)

The Spark join and pruning workloads used **1.2 million** synthetic shipment rows on one host with two Spark threads. Each variant ran three timed trials after warm-up and returned identical result digests. Shuffle counters are from the first measured trial. Selected file bytes describe candidate files. [Physical plans and timings](reports/lakehouse-benchmark.json)

![Independent experiments. Spark Gzip CSV 1.2324 seconds and Snappy Parquet 0.5972 seconds. DuckDB CSV 7,569,500 bytes, Zstd Parquet 369,683 bytes, partitioned Parquet 494,446 bytes. Delta compaction 24 files to 1.](reports/storage-layout.png)

Snappy Parquet ran the 600,000-row Spark aggregate faster than Gzip CSV and occupied more disk space in that experiment. In the separate DuckDB layout test, Zstandard Parquet occupied 369,683 bytes for 300,000 rows. Delta compaction preserved 37 route totals and the earlier table version. Its two scan timings used different cache states. [Benchmark methodology](reports/lakehouse.md) · [DuckDB layout trials](reports/layout.json)

## Architecture

**Solid nodes and paths** show components exercised locally. **Dashed nodes and paths** show managed deployment configurations. The Glue transformation also ran on local Spark, and an S3-compatible local endpoint exercised the object delivery protocol.

```mermaid
flowchart LR
    PG[(PostgreSQL)] -->|WAL| Connect[Debezium + Kafka Connect]
    Connect --> Avro[Kafka / Avro registry]
    Avro --> Bridge[Canonical events]
    Bridge --> Stream[Spark Structured Streaming]
    Extract[Snapshots / API / files] --> Raw[Immutable raw observations]
    Raw --> Stream
    Stream --> Delta[Delta Bronze / Silver / Gold]
    Delta -.-> UC[Governed Databricks views]
    Raw -.-> Glue[Glue / Parquet COPY manifest]
    Glue -.-> Athena[Athena verification]
    Glue -.-> RS[Redshift + dbt]
    Raw --> Local[Local DuckDB + dbt]
    RS -.-> Mart[Validated business products]
    Local --> Mart
    Delta --> Compare[Metric parity checks]
    Mart --> Compare
    Mart --> BI[Power BI Desktop]
    Mart --> API[FastAPI]
    Mart --> ML[Versioned features + MLflow]
    classDef managed stroke-dasharray: 6 4,stroke-width:2px;
    class UC,Glue,Athena,RS managed;
```

Terraform mock plans, offline Redshift dbt parsing, and Databricks bundle and wheel checks cover configuration. Managed AWS and Databricks execution, IAM and Unity Catalog enforcement, Power BI Service refresh, cloud billing, and production security guarantees remain unverified. [Architecture and ownership](docs/architecture.md) · [Deployment and cost boundaries](docs/cloud.md)

## Quick start

Use **Python 3.12** in a fresh virtual environment. The portable path runs with local files, SQLite, DuckDB, and loopback HTTP. It needs no containers or service credentials.

```sh
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-ci.lock
python scripts/demo.py --work .p7/demo
```

On Windows PowerShell, activate with `./.venv/Scripts/Activate.ps1` or invoke `./.venv/Scripts/python.exe` directly. The default fixture publishes 100 shipments, 91 completed deliveries, 45 on time, and a traceable zero outstanding balance for I0. Inspect `.p7/demo/demo.json` for the release ID, access results, and MLflow run. The recorded logistic model's Brier score was **0.3831** versus **0.2553** for the constant baseline. Lower is better. [Representative output](reports/consumer-demo.json)

| Mode | Requirements and entry point |
|---|---|
| Portable warehouse, API, and ML | The commands above. The recorded warehouse reconstruction took 28.604 s in one trial, including landing, dbt validation and CSV export. Dependency installation and the full demonstration add time. |
| Live local CDC | Linux containers, Docker Compose v2, and the source dependencies. Kafka and PostgreSQL bind to loopback. [Start, verify, and stop CDC](sources/README.md) |
| Spark lakehouse | Linux or WSL, Java 17 or 21, Python 3.12, and Maven access on first run. Use file catch-up, Kafka catch-up, continuous processing, or publication only. [Spark commands](lakehouse/README.md) |
| Orchestration and BI | Airflow uses a Linux container, and the report uses Power BI Desktop on Windows. [Airflow interval replay](docs/operations.md#run-airflow-locally) · [Power BI Desktop](dashboards/README.md) |

Repeat with the same seed and scale to exercise checkpoints. Use a separate work directory for a different fixture. A first-time Spark dependency failure usually requires checking Java and Maven reachability. A file or API checkpoint conflict requires checking the input digest or consumed prefix before rerunning. [Operational runbooks](docs/operations.md)

## Implementation and provenance

- [Canonical contracts](contracts/README.md), [source schemas and ingestion](sources/README.md), and [streaming checkpoints](lakehouse/README.md)
- [Warehouse and dbt models](warehouse/README.md), [financial and membership semantics](docs/business-products.md), and [quality evidence](reports/verification.md)
- [Infrastructure and deployment](docs/cloud.md), [Databricks bundle](databricks/README.md), and [operating procedures](docs/operations.md)
- [Original engineering, upstream technologies, and repository terms](docs/provenance.md)
