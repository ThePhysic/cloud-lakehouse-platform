# Operating the demonstration

Run the quickstart in the repository README. A successful dbt process produces a candidate. The source-control comparisons and the publication record determine which release consumers may read. For the local API use the release state directory; for Spark use the Gold publication marker and its pinned version. Restrict write access to ingestion or publication identities.

| Symptom | Inspect | Recovery and evidence to check |
|---|---|---|
| File retry, truncated file, or API cursor conflict | Compare the manifest digest, raw object and checkpoint. A changed consumed API prefix returns HTTP 409. | Retry the same complete object. For a rewritten prefix, ingest a new source generation and reconcile the revisions. Inspect rejected rows and source counts. |
| Kafka lag or disconnected source | Inspect Connect task status, source WAL position, broker partition offsets and the bridge group. | Resume the same slot and consumer group. Reconcile delivery revisions and source snapshot after catch-up. [CDC runbook](../sources/README.md) |
| Failed Spark micro-batch or very late shipment | Inspect the source offsets, Spark progress, durable Bronze records, checkpoint and late-row counts. | Restart the same query with its original checkpoint. Reconcile the Silver revision and current state, then validate the cutoff against the independent oracle. For an incompatible state schema use a new checkpoint and isolated replay. [Streaming runbook](../lakehouse/README.md) |
| Spark slowdown or too many files | Inspect the physical plan, shuffle bytes, skew, file count and partition filters. | Reproduce the benchmark before changing broadcast or partition settings. Compare result digests as well as elapsed time. [Performance report](../reports/lakehouse.md) |
| Wrong balance or blocked period close | Inspect the failed warehouse attempt, outstanding cents per invoice and allocation provenance. The previous publication remains readable. | Correct the authoritative record with a new version, ingest it and rerun the affected interval. Compare balances, membership history and product hashes against a clean reconstruction. [Financial experiment](../reports/warehouse-experiment.json) |
| Stale dashboard or unexpected access | Check the report's release ID and as-of date, last successful publication, failed attempts, role and grants. | Fix the underlying job or role assignment. Run the allowed and denied queries, then refresh the report against the intended release. |
| Unexpected managed usage | Inspect the exact account, job run, workgroup, compute duration and scan counters. | Stop the identified demonstration workload, preserve its evidence and review the scoped teardown. [Resource ownership](cloud.md) |

### Run Airflow locally

The daily DAG resolves and validates one sealed interval, passes its digest through XCom, then builds, reconciles and publishes. The source controls for a daily close cover the final UTC microsecond of the day. Earlier fixtures stamped at `23:59:59Z` attest to that earlier instant. To publish a new daily close from a legacy fixture, regenerate its controls from the authoritative source and seal a new delivery. Keep the old sealed delivery with its historical release. For the March 31 fixture, `airflow dags test` uses the April 1 boundary. A missing delivery fails the verification task. When two corrected deliveries exist for the same interval, supply the intended digest as the DAG's `delivery` parameter.

Build `docker build -f orchestration/Dockerfile -t p7-airflow:local .`. From a POSIX shell in the repository root, use the quickstart's generated data directory in a disposable Linux container:

```sh
docker run --rm -v "$PWD/.p7/demo:/workspace/p7" --entrypoint /bin/bash p7-airflow:local -ec \
  'airflow db migrate && airflow dags list-import-errors && airflow dags test p7_daily_publication 2025-04-01'
```

For interactive use, the Compose `workflows` profile runs Airflow locally and mounts `.p7` at `/workspace/p7`. Set the source-service environment variables listed in the source guide before invoking the combined Compose configuration. Stage deliveries directly under that root when using the profile. The separate `p7_managed_validation` DAG requires a manual trigger and external deployment settings. [Airflow data interval semantics](https://airflow.apache.org/docs/apache-airflow/2.10.5/core-concepts/dag-run.html)

### Verification objectives

Require zero unexplained differences in invoice balances and compared logical records, one effective membership plan per business instant, and zero publication of a failed candidate. For the demonstration API, flag publications older than 24 hours and expose the underlying business date separately. The wall-clock indicator can be fresh even when a user is viewing a historical business period. Use Spark progress and the recovery experiment to evaluate restart duration and backlog on the recorded host. These are development measurements.

Inspect the actual seed, cutoff, runtime, plan, trial count and measurement boundary before comparing reports. The developer's workstation has access to the demo database and generated credentials. The service roles protect API queries, while production-equivalent IAM and Unity Catalog validation require separate managed runs.
