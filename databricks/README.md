# Managed logistics demonstration

The `catchup` job consumes Kafka into restricted Delta tables at a dedicated S3 external location, publishes a validated release, and then refreshes Unity Catalog materialized views. The streaming checkpoints belong to the catch-up task. Airflow can schedule this job using a finite Jobs API run with an interval-specific idempotency token and poll its terminal state. The job has no separate schedule.

## Deployment

Use an authorized Databricks on AWS workspace, a dedicated-access DBR 17.3 LTS cluster with auto-termination, a serverless-enabled declarative pipeline, a UC catalog/schema, and reachable Kafka brokers. Supply the cluster environment variable `P7_KAFKA_OPTIONS_JSON` using a secret reference for SASL/TLS settings. Use `{}` only for a suitably isolated broker that requires no options. Local Python bundle builds require pip and wheel build dependencies.

Set `BUNDLE_VAR_cluster_id`, `BUNDLE_VAR_kafka_bootstrap`, `BUNDLE_VAR_lake_root`, `BUNDLE_VAR_catalog`, `BUNDLE_VAR_schema`, `BUNDLE_VAR_cutoff` and `BUNDLE_VAR_controls_path`. The last value is a UC volume path to the independently produced ledger for the exact cutoff. Grant the job identity access to those controls and narrowly scoped Kafka and external-location credentials for the lakehouse. The pipeline identity needs read access to the Gold products/manifest and permission to create or refresh materialized views in the target schema. Grant the orchestrator permission to run the job.

From this directory, within the authorized deployment window:

```sh
databricks bundle validate -t demo
databricks bundle deploy -t demo
databricks bundle run catchup -t demo
```

Use the named job parameters `cutoff` and `controls_path` for later intervals. Daily ledgers close at 23:59:59.999999 UTC. The cutoff string must match the ledger's `as_of` field. Record the job and pipeline run IDs, release UUID, source cutoff, Silver history version, shipment and receivables view row counts, and the provisional carrier view's last visibility time. The pipeline identity also needs read access to the operational shipment feed. Replay the interval and compare business values.

Run `access.sql` with an administrative identity after the products exist. Test each grant using the named role's actual identity. A business analyst's query of shipment performance should succeed and its query of invoice receivables should fail with a permissions error. Check inherited catalog/schema privileges and underlying S3 access if both succeed. Keep analysts off the external location and raw Bronze paths. Inspect the named views in Catalog Explorer; the stored event IDs and source versions provide record-level drill-through beyond table lineage.

After evidence collection, use `databricks bundle destroy -t demo` for these bundle-owned resources. Stop only the explicitly designated demonstration compute and apply the documented storage retention rules separately. The bundle references an existing cluster. A local run validates portable Spark/Delta transformations. Managed run IDs, UC grants, pipeline refresh, and actual cloud charges require a workspace exercise.

[Bundle resource configuration](https://docs.databricks.com/aws/en/dev-tools/bundles/resources)
