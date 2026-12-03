# Reproduce ingestion and CDC

Run from the repository root with Python 3.12, Docker Compose v2, and Linux containers. The commands below use PowerShell. Generate the two local passwords once for each new Compose volume set. Reuse them for subsequent restarts. The capture identity has replication privileges and read access to the two business schemas. Local broker and registry traffic stays on the loopback-bound development network. Use the cloud deployment's separate trust boundary for managed services.

```powershell
py -3.12 -m venv .venv-sources
./.venv-sources/Scripts/python -m pip install -r ingestion/requirements.txt
$env:P7_POSTGRES_PASSWORD = [guid]::NewGuid().ToString("N")
$env:P7_CDC_PASSWORD = [guid]::NewGuid().ToString("N")
./.venv-sources/Scripts/python -m sources.generate --output .runs/source --scale 100 --seed 42
docker compose -p p7-cdc -f compose.sources.yaml up --build --wait -d
./.venv-sources/Scripts/python -m ingestion.verify_cdc .runs/source --report .runs/cdc-observed.json
docker compose -p p7-cdc -f compose.sources.yaml stop
```

The audit initializes relational schemas, loads a consistent January source state, registers the Debezium connector, consumes its initial snapshot, commits changes, and compares every canonical revision and the complete current state with the source fixture and an independent repeatable-read PostgreSQL extraction. A second audit against the same volume revalidates the current state and committed offsets. Stop preserves local progress. Start a new Compose project on the same loopback ports after stopping its predecessor to measure first-run behavior again. Raw topics and table history remain scoped to each project's volumes.

`snapshot.jsonl` contains one latest record per identity at the January 31 snapshot boundary. `changes.jsonl` contains subsequent arrivals, including an intentionally repeated payment. A backdated membership correction arrives on March 20. `events.jsonl` concatenates the two exports. `authoritative.jsonl` is the generator's March 31 source state. The independent business controls in `snapshot_oracle.json` and `oracle.json` accumulate from the simulated source transactions while generating relationships. Reference state names and codes come from the included Census subset. Every customer, shipment, payment, visit and member is synthetic.

## Land validated files and API pages

```powershell
$python = './.venv-sources/Scripts/python'
$manifest = Get-Content -Raw .runs/source/manifest.json | ConvertFrom-Json
& $python -m ingestion.batch --landing .runs/intake.sqlite file --source january --path .runs/source/snapshot.jsonl --sha256 $manifest.snapshot.sha256
& $python -m ingestion.batch --landing .runs/intake.sqlite file --source changes --path .runs/source/changes.jsonl --sha256 $manifest.changes.sha256
& $python -m ingestion.batch --landing .runs/intake.sqlite export --path .runs/accepted.jsonl
```

The local landing database commits immutable raw bytes, accepted revisions and line-level quarantine diagnostics together. Its 64 MiB per-document limit requires larger backfills to arrive in independently checksummed parts. CSV and Parquet inputs carry a JSON-encoded payload field. JSONL records carry an object. JSON inputs accept an array or an API response with an `items` array. Intake requires an independently supplied producer digest. An interrupted intake can be retried from the manifest. Checkpoint and validation status describe ingestion progress. The serving layer controls publication.

An unreadable document retains its raw bytes and one `malformed_document` diagnostic at line zero. The entire document's parsed rows roll back if a structural error appears after valid records. Individually malformed JSONL records and contract failures have their own record positions. Daily source controls cover the final microsecond of their UTC reporting date.

Start the simulated source API in a terminal with a local `P7_API_TOKEN` and run the client from another terminal with the same token. The cursor verifies the previously consumed prefix. A producer may append complete newline-terminated records, including observations with older business timestamps.

```powershell
python -m sources.api .runs/source/events.jsonl
python -m ingestion.batch --landing .runs/api.sqlite api --source local-api --url http://127.0.0.1:18085/v1/events
```

## Recovery

| Symptom | Diagnostics and supported operation |
|---|---|
| File hash mismatch or truncated API page | Check the source manifest or HTTP result. Finish the upload and retry the same source. Reinspect accepted counts and the last committed cursor. |
| API returns 409 | The producer rewrote a consumed prefix. Preserve the old landing data, establish a new source generation under a new ingestion source name, and reconcile changed or conflicting revisions. |
| API returns 422 or 503 | Inspect the source feed for malformed JSON (422), missing files or an incomplete final record (503). Correct the source and resume from the last durable cursor. |
| Source revision rejected | Look up the diagnostic reason, digest and line in `quarantine`. With source-owner access inspect the matching retained raw object. Submit a corrected revision with a higher source version, then rerun validation and publication. |
| Connector stops or lag grows | Inspect `GET /connectors/p7-source/status`, the Kafka group offsets, and PostgreSQL's `pg_replication_slots`. Restart the same worker with its Kafka offset topics and slot available. If the bounded WAL retention loses the slot, create a new isolated snapshot and reconcile the authoritative state before switching consumers. |
| Bridge interrupted | Restart the bridge with the original group. It acknowledges the canonical sink before committing source offsets. A failure between those operations permits duplicate delivery. Verify source IDs, versions and financial totals after replay. |
| Unknown Avro schema ID or corrupt wire record | Inspect restricted source topic, partition and offset from the quarantine record. Verify the writer schema and produce a corrected record. A registry outage or malformed registry response stops the bridge until the schema service recovers. |
| Unexpected deletion | Locate the physical delete before-image and matching tombstone. The bridge emits a versioned delete for the physical delete and counts the compacted tombstone separately. The source writer preserves the effective delete instant in the before-image. |

The demo uses a single Kafka broker and a bounded synthetic dataset. Kafka authorization, TLS, replicated failover, and multi-machine throughput require separate infrastructure validation. [Debezium PostgreSQL lifecycle](https://debezium.io/documentation/reference/2.7/connectors/postgresql.html)
