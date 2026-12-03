# Source integration, CDC and recovery

The local verification loaded a synthetic January snapshot, followed by March-close changes, through PostgreSQL logical replication, Debezium, Kafka Connect, Schema Registry and a checkpointed Kafka consumer. All 1,765 event payloads and identities matched the expected business revisions. The resulting 1,633 current records matched both the repeatable-read source extraction and the generator's independent final state. [Recorded CDC run](ingestion-cdc.json)

| PostgreSQL operation | Canonical revisions |
|---|---:|
| Snapshot reads | 581 |
| Inserts | 1,053 |
| Updates | 130 |
| Deletes | 1 |

A repeat payment in the source feed produced a single logical payment. The bridge restarted from its committed positions and read zero pending records. Schema Registry accepted an optional field with a default, rejected an added required field and rejected a change to the monetary field's type. The same clean source can be used by a new consumer group to replay retained history.

A separate experiment deliberately omitted a payment insert, a delivered shipment update and a visit delete from the consumer input, then duplicated a payment. Reconciliation identified and repaired the three affected revisions. It used the source snapshot for missing or stale current rows and the retained delete event for the extra visit. The repaired state matched the source. An absent source key with no retained deletion evidence raises an investigation error. [Observed repair](ingestion-repair.json)

A second run used seed 318, scale 32 and a fresh Docker Compose project. Its PostgreSQL snapshot produced 215 rows. The subsequent 348 inserts, 47 updates and one delete brought the total to 611 distinct canonical revisions and 562 current rows. The PostgreSQL extraction and synthetic source controls agreed. Reapplying the source changes wrote zero revisions. The bridge restart read zero pending records. Omitting three changes and duplicating a payment again required three repairs before all 562 records matched the source. Reproduce this run by changing the generator seed, scale and Compose project name in the [source instructions](../sources/README.md).

The local manifest ingestion benchmark used seed 42 and 300 synthetic shipments and memberships. Each of three trials used two new SQLite stores, retained the operating system's file cache, and compared every stored revision after processing. Full replay processed 5,225 records in a median 1.219 seconds. Applying the last interval to an existing store processed 523 records in a median 0.175 seconds. The complete ledger digests matched. The trial measured local disk and validation work on one Windows host. [Input sizes, individual measurements and software versions](ingestion-batch.json)

The CDC timing includes a bounded wait for the topic to become idle, offset commits, verification reads, and localhost transport. It measures end-to-end demonstration time. The PostgreSQL writer supplies monotonically increasing entity revisions. Delivery across independent raw table topics may interleave. The bridge stores the source LSN and Kafka position with canonical events, and consumers use entity versions when rebuilding state. [Source setup, permissions and recovery](../sources/README.md)

```powershell
python -m ingestion.verify_batch --report .runs/batch-recheck.json
python -m ingestion.reconcile --report .runs/repair-recheck.json
python -m pytest -q tests/sources
```
