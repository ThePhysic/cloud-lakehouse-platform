# Architecture and engineering decisions

| Owner | Durable record | Responsibility |
|---|---|---|
| Domain source | Operational PostgreSQL rows, transaction log, independent closing ledger | Establish the business fact, its revision and financial control totals |
| Ingestion | Checksummed source object or API page, source position, versioned envelope | Preserve what arrived and enable replay. The raw write and ingestion checkpoint have distinct meanings from a published result. |
| Lakehouse | Bronze observations, Silver revision history and current state, Gold data and publication marker | Maintain event-time processing and validated logistics products. Stage multi-table results before making a release visible. |
| Warehouse | Typed landing rows, dbt models, tested release | Construct analytical facts, effective-dated dimensions and periods. Apply shared input contracts and compare chosen metrics to Spark. |
| Consumers | Published product tables, release manifests, model artifacts | Pin the version read, respect the role grant, and report the business cutoff and publication time. |

The warehouse and lakehouse work from equivalent canonical observations. The managed warehouse accepts a COPY manifest of explicitly listed Parquet files. Glue prepares these files in a job-specific directory. Athena inspects that prepared version. Delta is written only by its owning Spark pipeline. No cross-engine reader needs to modify another engine's transaction log.

### Contracts and time

Identifiers and entity versions establish logical identity. Kafka partitions provide ordering for a key. A source transaction position, event occurrence time, ingestion time, financial effective date and publication timestamp answer different questions. The membership history resolves corrections at the same effective instant using the source revision. The shipping stream bounds its operational state with watermarks and retains durable observations for reconciliation. The independent closing ledger checks whether a state reconstructed from observations is complete. [Canonical contracts](../contracts/README.md) · [Lakehouse semantics](../lakehouse/README.md)

### Dimensional relationships and record lineage

The membership join selects the interval containing the visit or charge time. Finance aggregates adjustments and allocations to invoice grain before it joins them, which prevents a two-payment invoice from multiplying its adjustments.

```mermaid
erDiagram
    CUSTOMER ||--o{ SHIPMENT : orders
    SHIPMENT ||--o{ INVOICE : billed_for
    INVOICE ||--o{ ADJUSTMENT : adjusted_by
    INVOICE ||--o{ ALLOCATION : settled_by
    PAYMENT ||--o{ ALLOCATION : distributed_as
    MEMBERSHIP ||--|{ MEMBERSHIP_HISTORY : effective_versions
    MEMBERSHIP_HISTORY ||--o{ VISIT : attributed_at_visit
    MEMBERSHIP_HISTORY ||--o{ BILLING : attributed_at_charge
    LOCATION ||--o{ VISIT : hosts
    PLAN ||--o{ MEMBERSHIP_HISTORY : prices
```

For invoice I0, the report total follows the recorded route below.

```mermaid
flowchart LR
    P["I0 in PostgreSQL"] --> C["Debezium invoice partition 2, offset 25"]
    C --> K["p7.events partition 0, offset 489"]
    K --> S["Delta revision with original source position"]
    S --> G["Gold receivables at the release cutoff"]
    P --> W["Warehouse invoice, adjustments and allocations"]
    W --> F["I0 balance plus six source contributions"]
    F --> R["Finance report and API"]
```

The Kafka topic coordinates belong to the measured fixture run. A new deployment can assign different positions. [Live CDC trace](../reports/lakehouse-cdc.json)

### Choosing the processing engine

The warehouse earns its place through period reporting, event-time dimension joins, exact financial amounts and tests visible in dbt. The lakehouse earns its place through partitioned Kafka sources, stateful windows, replayable Delta history and measurements of shuffle and scan costs. Only shipment counts and per-invoice balances require duplicate independent implementations for parity. Existing portfolio projects informed the publication and recovery design. The commerce platform's checksum and release-pointer approach and the knowledge graph's independent replay comparison were inspected. P7 implements its own event contracts, ledger controls and Spark/dbt calculations in this repository.

### Ownership of scheduling

The daily Airflow DAG resolves the data interval, verifies its delivery digest, and passes that digest to the warehouse job. A delivery carries closing controls for its reporting date. Separate state directories preserve the releases for different daily cutoffs. The managed DAG accepts an explicit date and digest. It can call a finite Databricks catch-up job alongside a Glue, Athena and Redshift sequence. An independently running streaming query owns its checkpoints and lifecycle. Give each checkpoint exactly one active owner.

### Privacy and retention

The public reference license and attribution accompany the input. All customer, member, carrier and financial identities are generated. Give analytical readers views or APIs scoped to the products they need. Restrict the raw zone, event history, full invoice lineage, source control files and ML feature inputs to appropriate service identities. The local developer who owns the source and release files can read them directly. API roles govern HTTP access.

The temporary S3 configuration versions objects. Delivery data, receipts, prepared files, quarantine, export manifests and Athena results expire after 30 days. Their noncurrent versions expire after seven more days. Deployment scripts stay available for the lifetime of the infrastructure. A business delete produces a versioned change and affects the current analytical view. A physical erasure additionally requires identifying raw observations, Delta history and backups, warehouse releases, BI imports, exports and derived ML datasets. The demo does not automate that cross-system erasure. Keep generated secrets, Terraform state, local databases, data products and tracking stores outside Git.
