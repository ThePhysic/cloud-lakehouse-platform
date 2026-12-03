# Logistics lakehouse

A shipment can arrive twice, arrive after a later shipment version, or be corrected days after its delivery. The operational feed bounds state using event time. The authoritative product uses the entire accepted version history and independently reconciles shipment classifications and receivables before making a release visible.

## Run locally

Use Linux or WSL with Python 3.12 and Java 17 or 21. Run these commands from the repository root. The first Spark start resolves the Delta jars from Maven. A Kafka run also resolves the Spark Kafka connector.

```sh
python -m venv .venv-spark
. .venv-spark/bin/activate
pip install -r lakehouse/requirements.txt
export PYSPARK_PYTHON="$(command -v python)"
python -m sources.generate --output .runs/spark-fixture --seed 42 --scale 100
mkdir -p .runs/spark-landing
cp .runs/spark-fixture/events.jsonl .runs/spark-landing/001.jsonl
python -m lakehouse.job --input .runs/spark-landing --output .runs/lake \
  --cutoff 2025-03-31T23:59:59.999999Z --oracle .runs/spark-fixture/oracle.json \
  --progress .runs/spark-progress.json
python -m lakehouse.operations --lake .runs/lake --html .runs/operations.html
```

Open the generated HTML for a carrier-level view of deliveries and delays. The last column measures Bronze landing to visibility in the operational Delta feed. The source clock in this historical replay represents simulated business time. Add `--refresh-seconds 30` to keep the dashboard updated as new micro-batches commit.

After the CDC stack is running and its audit has finished, use `--kafka 127.0.0.1:19092` instead of `--input`, and select a fresh lake root for the new source. From another container on the source Compose network, use `kafka:9092`. A bounded catch-up consumes through the high offsets at run start. To keep the four stream queries running together:

```sh
python -m lakehouse.job --mode live --kafka 127.0.0.1:19092 --output .runs/live-lake
```

Run one streaming driver per lake root. A separate finite process can use `--mode publish --output .runs/live-lake --cutoff ... --oracle ...` against a pinned history version; reconciliation blocks an incomplete cut. Place immutable JSONL files in a dedicated landing directory using an atomic rename on the local filesystem. The generator's directory also contains control and reconstruction data and must remain separate.

## Ownership and time

| Dataset | Responsibility and grain |
|---|---|
| `bronze/events` | Raw text, parsed envelope, arrival time, contract outcome, and source position per observation. Kafka origin includes topic, partition and offset. The restricted raw message retains PostgreSQL change provenance. |
| `quarantine` | Diagnostic rule, event ID, origin, timestamp, and raw SHA-256 for a rejected observation. Resolve the origin under privileged access. |
| `silver/history` | One canonical observation per globally stable event ID and per source, entity type, business ID and version. Reusing either identity with changed envelope fields stops processing. Transport provenance may differ on redelivery. |
| `silver/current` | Highest known version per source/type/ID, including delete markers. Consumers of active state filter to upserts. |
| `operational/shipment_events` | Provisional shipment feed deduplicated by source/event ID within a two-day event-time watermark. The dashboard selects the highest accepted version per shipment. |
| `gold/shipments`, `gold/receivables` | Shipment counts per release, and exact USD cents per invoice per release. Versioned exports carry the same results. |
| `publications` | Gate for a complete release. Each marker records its cutoff, UUID, immutable export path, source history version, publication time, successful independent checks and control digest. |

Both event occurrence and source observation must be at or before the cutoff. Among eligible versions, the greatest entity version wins. A delete removes the entity. A shipment enters the count at dispatch and becomes completed at actual delivery. A delivery at or before the promised time is on time. Daily controls end at the last UTC microsecond, and intraday controls apply through their specified instant. The reconciler checks the three shipment counts, total payment receipts, every invoice balance and total outstanding. Each invoice references a dispatched shipment belonging to the same customer. Its balance equals issued amount plus signed adjustments minus allocated payments. Valid allocations match both sides in currency and account for each payment. The source contract uses USD.

The fixture starts from a January 31 source snapshot. For an earlier historical report, extract the applicable earlier snapshot and changes and supply independent controls for that cutoff.

Gold uses a single historical source owner per logistics entity type and business ID. A second source claiming the same key blocks publication even if that source later deleted its copy. Unique partner-owned records can contribute alongside PostgreSQL records.

Read both Gold products for the same committed `release`. A crash between independent Delta writes may leave unreferenced files or rows. External parity checks use the single JSON record under the export's `release_metadata/` directory. The driver writes that record after the Delta marker commits. If metadata export fails, rerun publication to produce a complete new export. Older exports can be regenerated from retained source data and independently verified controls. The previous Delta release remains queryable. Records beyond the watermark can be dropped from the operational feed. Bronze and Silver retain them for reconciliation. The `numRowsDroppedByWatermark` state statistic records the live exclusion.

## Operating the lakehouse

| Symptom | Diagnostic and recovery |
|---|---|
| Job restarts after writing history but before updating current | Preserve the four checkpoint directories. Restart with the same source, topic and root. The history merge accepts repeated versions, and the current merge advances only to a higher entity version. Compare logical current state with a source snapshot before publishing. |
| New release is missing | Inspect the task error, versioned `quality/<attempt>` for row-level violations, contract quarantine, upstream lag and previous publication time. Correct the authoritative record with a new version or restore missing source records. Rerun against matching independent controls. |
| Contract failure | Identify the rule and raw origin from quarantine. Correct the producer or explicitly version its contract and transformation. Deliver a corrected revision and verify its route through Silver and into the next release. |
| Equal-version conflict | Compare the conflicting observations in restricted Bronze with the source owner. Reconstruct from the corrected authoritative source history in a fresh lake/checkpoint namespace and validate against controls before switching readers. |
| Upgrading an older lake to strict event identity checks | New arrivals are checked against retained Silver columns. To validate old Bronze deliveries that may already have collapsed to one Silver revision, replay the original source observations into a fresh lake root. Compare its governed products with the old release and independent controls before promotion. |
| Stream falls behind | Inspect Kafka end offsets, backlog, input rate, batch duration, state rows and watermark advancement in the saved progress or Spark UI. Check partition skew and worker health. Preserve Kafka retention headroom; recover from source snapshots if required offsets have expired. |
| Stream query or state schema changes | Version the checkpoint namespace and reconstruct into a separate destination. Reconcile against the old published state before switching. Keep the current checkpoints available for rollback. |
| Spark slowdown or many small files | Inspect measured plan and scan metrics, then reproduce the join, date-scan and compaction experiments. Do maintenance against an authorized path. Preserve Delta retention adequate for replay, readers and investigation. |
| Investigating a prior report | Read the marker's captured Silver history with `option("versionAsOf", n)`, filter the business entity and compare source versions and event IDs. Follow Bronze origin to the raw input. Respect retention for old Delta files and backups. |

## Reproduce the experiments

The independent demonstration ledger is a driver-readable JSON file containing every expected invoice balance. Choose fixture sizes that fit that ledger in driver memory. The 1.2 million-row Spark optimization benchmark generates its own partitioned shipment workload without constructing an invoice-control dictionary.

```sh
python -m pytest -q tests/lakehouse
python -m benchmarks.spark.shipments --output .runs/spark-benchmark.json
python -m benchmarks.spark.compact --output .runs/compaction.json
python -m benchmarks.spark.file_formats --output .runs/file-formats.json
python -m benchmarks.spark.schema_evolution --output .runs/schema-evolution.json
python -m benchmarks.spark.cdc_trace --lake .runs/kafka-lake --snapshot .runs/source/authoritative.jsonl \
  --progress .runs/kafka-progress.json --output .runs/kafka-audit.json
```

The tests require a local Spark runtime. A replayable transactional Kafka integration additionally needs the source Compose services and a completed source audit. For managed deployment use the Databricks bundle and its grants. [Databricks deployment](../databricks/README.md) · [Measured results](../reports/lakehouse.md)
