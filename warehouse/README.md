# Warehouse publication

Run the commands from the repository root in Python 3.12. Each run consumes an append-only snapshot or change batch and an independent closing control for the same UTC day.

```sh
python -m pip install -r warehouse/requirements.txt
python -m sources.generate --output .p7/source --seed 42 --scale 100
python -m warehouse.run --input .p7/source/snapshot.jsonl --state .p7/warehouse --as-of 2025-01-31 --oracle .p7/source/snapshot_oracle.json
python -m warehouse.run --input .p7/source/changes.jsonl --state .p7/warehouse --as-of 2025-03-31 --oracle .p7/source/oracle.json
python -m warehouse.experiment --work .p7/warehouse-experiment-01 --report .p7/warehouse-experiment.json
```

The experiment needs a new working directory. It injects an extra credit, verifies that the prior published release remains available, tombstones the credit and compares every product with a clean reconstruction and duplicate delivery. Its local timings include test execution and export overhead.

## Model and publication

The daily source control includes observations through the last microsecond of the requested UTC date. An observation at midnight qualifies for the following day's close. The same instant and independent source controls are used for Spark parity checks.

```mermaid
flowchart LR
    A[Durable event batch] --> B[Immutable event history]
    B --> C[Point-in-time entity versions]
    B --> D[Membership revisions]
    D --> E[Effective-dated membership dimension]
    E --> F[Visits and billing]
    E --> G[Monthly membership and cohort facts]
    C --> H[Shipment and receivables facts]
    H --> I[Financial and source controls]
    G --> I
    I --> J[Published marts and release manifest]
```

The incremental event ledger uses committed landing batch sequence, so a correction with an old effective time still enters the next build. Membership revisions are typed incrementally. The date-bound joins and marts are views over those physical tables. This keeps corrections to early plan changes visible to downstream facts and avoids copying all warehouse marts on every staging write. A single writer serializes staging, build and publication. Landing commits precede dbt so a failed candidate can be diagnosed and rerun. Repeated event IDs or entity versions must have identical observations. A conflicting identity fails admission.

- **Membership history** uses one surrogate key per membership and effective interval. Equal effective times select the latest known entity version. A tombstone terminates the prior interval. Visits and billings join on the business timestamp in the half-open interval. An unresolved temporal join blocks publication.
- **Membership reporting** counts opening active memberships immediately before the first instant of each month and closing active memberships immediately before the next reporting day. Retained members are active at both boundaries, attributed to the opening location. Churn is opening-active members who are inactive at close divided by opening active members. This endpoint definition excludes within-month activations that cancel before close. MRR sums contractual monthly subscription prices of closing active memberships in USD cents. Billing charges and cash receipts are separate facts. Cohorts group by the month of first observed effective membership.
- **Membership acquisition** counts the first known effective membership at its opening site, including enrollments that transfer or end before period close. A previously opened site with no closing memberships reports zero in the latest period.
- **Capacity utilization** divides visits by the sum of daily capacity across sites. A site contributes on UTC dates when it operated for any part of the day. The latest operating capacity on that date supplies its whole-day denominator. Opening, closure and reopening are effective at the source event time. Visits must fall inside an operating interval. The location dimension keeps the latest known name of each historical site for report drill-down.
- **Freight operations** counts one row per shipment. Completed shipments have a delivered state and a qualifying delivery time. The on-time denominator includes completed shipments only. A delivery at the promised instant is on time. Features use attributes from the first observed dispatched version when it preceded delivery, with separate prediction and label-availability timestamps.
- **Finance** uses signed invoice adjustments, positive payment allocations and integer cents. Issued amounts plus effective adjustments minus valid applied payments equal receivables. Tests block overallocations, negative balances, duplicate logical records and unmatched financial references. The independent control compares every invoice and the closing portfolio totals. The contract currently supports USD. Age buckets count calendar days past due on the reporting date. `receivable_lineage` maps each invoice to the source event IDs and entity versions contributing to its balance.

The last successful local release lives at `STATE/releases/<release_id>/`. Readers pin a release using `STATE/current.json`, which moves atomically only after dbt tests and source controls pass. A historical run writes its own release and preserves any newer current reporting date. Snapshot readers can open CSVs and verify hashes against that release's manifest. Freshness comes from both business cutoff and wall-clock publication time. Replaying an identical result reuses its original publication time. Unsupported access to writable state can bypass these local protections; grant filesystem write access only to the warehouse worker. History starts with the initial authoritative snapshot and subsequent changes.

## Recovery and investigation

Facts and dimensions use entity type and business identifier to resolve relationships. If multiple authoritative systems claim the same business key, publication stops until the identifiers or source mapping are resolved.

On the first staging transaction after a UTC-format upgrade, the writer scans existing landing records by event ID and normalizes timestamp spellings in their JSON payloads. This preserves business instants and event IDs when replaying equivalent historical observations. Original source files and previously published releases retain their recorded bytes.

1. Inspect `STATE/attempts/*.json` for the affected interval. Failed source controls identify record IDs, expected and observed amounts. Failed dbt builds write `STATE/logs/<attempt>/build.log`, `target/run_results.json` and `target/manifest.json`. A process interrupted before writing its final status leaves a running attempt with an old start time.
2. Use `p7_work.reconciliation` for failed allocations, then `p7_landing.events` for original record IDs, revisions and timestamps. `p7_work` contains candidate state. Business users consume only published products.
3. Correct a source fact with a newer entity version or a tombstone. Rerun with the same independent controls or an updated authoritative control for a real source correction. An interrupted build can use the same batch and cutoff. Check that published sums, source differences and temporal joins pass and that the expected current release is visible.
4. If a reproducible historical build is needed, run the matching revision and equivalent source history using a fresh state directory. The experiment demonstrates full and incremental equivalence. Keep source and published history according to the retention policy.

## Redshift execution

Use an authorized, bounded Redshift deployment, an S3 read role restricted to its curated prefix and the same-region Parquet objects. Set `P7_RS_HOST`, `P7_RS_DB`, `P7_RS_USER`, `P7_RS_PASSWORD`, `P7_RS_COPY_ROLE`, and optionally `P7_RS_PORT`. Use a dedicated writer and database. Grant reporting identities access only to the approved tables in `p7_reporting`; financial tables and lineage require financial privileges. Keep `p7_landing` and `p7_work` private.

The managed publisher checks the catalog before creating its reporting tables with CTAS. A separate connection holds the writer lock through dbt validation and the final reporting transaction. Historical cutoffs older than the currently published Redshift day require a separate reporting database, which preserves the live readers' current data. [Redshift CREATE TABLE AS](https://docs.aws.amazon.com/redshift/latest/dg/r_CREATE_TABLE_AS.html) · [Redshift LOCK](https://docs.aws.amazon.com/redshift/latest/dg/r_LOCK.html)

```sh
python -m warehouse.redshift.load --manifest s3://bucket/warehouse_exports/release/manifest.json --batch-id source-release-17 --as-of 2025-03-31 --oracle controls/oracle.json
python -m warehouse.redshift.benchmark --repeats 3
```

Use an S3 COPY manifest containing mandatory Parquet objects and their byte lengths. The exact column order and types are defined by `warehouse.common.COLUMNS` and `COLUMN_TYPES`. The load uses bulk COPY, validates the staging contract, admits unique observations, builds with dbt-redshift, checks business controls, and replaces the reporting tables in one transaction. A dedicated lock table serializes cooperating loaders across staging, dbt and promotion. Store redacted `run_results.json`, the source manifest identifier and query measurements from an actual run for managed evidence. The benchmark alternates EVEN and ALL layouts for the small location dimension in a representative visits join, with result caching disabled and workload equality checked. Record the deployment's workgroup or node configuration and concurrent workload alongside its output. Local DuckDB evidence is recorded separately.
