# Managed deployment and cost

The project was authorized for local execution and deployment configuration. Terraform provider validation and mock plans exercise the default and private-warehouse configurations. The local S3-compatible test verifies the same delivery and receipt functions used in AWS. Spark, dbt and the Databricks wheel have separate local tests. AWS account runs, Redshift query plans, managed Databricks pipeline refresh and Unity Catalog permissions require an authorized environment.

### AWS resource ownership

Run Terraform from `infrastructure/terraform`. Required variables are `account_id` and `region`; the provider restricts operations to the named account. The default module defines a private encrypted versioned bucket, scoped service roles, a receipt Lambda, CloudWatch logs and error alarm, a two-worker Glue job, a Glue database and an Athena workgroup. The private Redshift Serverless namespace and workgroup are explicit options. Supply three compatible subnets in separate availability zones and the security group of a private SQL runner. The operator owns network connectivity, workload identity and secret injection. Require TLS and use the Secrets Manager managed admin credential only for initial setup; grant the dbt writer and reporting readers separate database privileges.

```sh
terraform fmt -check
terraform init -backend=false
terraform validate
terraform test
```

For an authorized deployment, configure a protected state backend with state locking, an AWS workload identity and an approved plan. Use Terraform outputs for all subsequent runtime settings. Keep saved plans and state files private. CI runs provider validation and mocked plans; its ordinary branch workflow uses no AWS credentials.

| Runtime setting | Source |
|---|---|
| `P7_BUCKET`, `P7_GLUE_JOB`, `P7_REVISION` | Terraform outputs `delivery_bucket`, `glue_job`, `transform_revision` |
| `P7_GLUE_DATABASE`, `P7_ATHENA_WORKGROUP` | `catalog_database`, `athena_workgroup` |
| `P7_RS_HOST`, `P7_RS_DB`, `P7_RS_COPY_ROLE` | Private endpoint, database `p7`, `copy_role` |
| `P7_RS_USER`, `P7_RS_PASSWORD` | Secret-injected deployment identity authorized for the P7 schemas |
| `P7_DATABRICKS_JOB`, `P7_CONTROLS_VOLUME` | Deployed catch-up job ID and the job-readable controls volume path |

The source uploader uses S3 PUT with an input checksum and a conditional create. S3 notifies Lambda only for delivery manifests. Lambda verifies the raw object's size and SHA-256 and creates a receipt. Its execution time is independent of dataset size. Historical, non-demo source deliveries should be partitioned before upload; the demonstration uploader uses single-part PUT.

Stage a delivery with `python -m cloud.stage EVENTS.jsonl --bucket BUCKET --as-of YYYY-MM-DD`. The receipt is addressed by day and SHA-256. Place its independently generated oracle on the runner at `$P7_DATA_ROOT/controls/DAY/DIGEST/oracle.json` and in the corresponding controls volume. The managed Airflow DAG takes `day` and `digest`. The finite Databricks job requires the matching events to be available on its Kafka broker. Configure its authentication and catalogue grants according to the bundle instructions. [Databricks deployment](../databricks/README.md)

Glue reads the receipted raw object, validates the shared contracts and writes an isolated attempt directory. A completed export lists the actual Parquet objects and lengths. A failing record yields a restricted quarantine entry and withholds that manifest. Athena queries the selected attempt, verifies row counts, and records scan bytes. Redshift COPY consumes the manifest, followed by dbt build, independent source-control reconciliation and reporting publication. Record the job/run/query IDs, result digests, access tests and actual cost before classifying any service as exercised. [AWS COPY documentation](https://docs.aws.amazon.com/redshift/latest/dg/t_loading-tables-from-s3.html)

The EMR Serverless experiment uses `cloud/emr_profile.py` and the sample Spark-submit payload. Substitute the `emr_script` output and a real versioned manifest. Use a temporary Spark application with auto-stop, a scoped execution role with read access to these objects, and a bounded execution timeout. The entry point reads only the manifest's files and reports counts by entity and operation with a physical plan. ECS and MSK are optional hosting choices; the exercised integrations use local containers and Kafka.

An Airflow retry reattaches to the previous Databricks run. An observed terminal failure permits the next numbered attempt to start fresh. A timeout while observing a job keeps its original run identity. For a deliberate CLI replay, provide a new `--invocation` value. The Athena catalog table name incorporates the prepared object location so a rebuilt Glue attempt is queried at its own prefix.

### Cost experiment and teardown

The comparable layout query on 300,000 synthetic shipment rows used two DuckDB threads. The CSV occupied 7,569,500 bytes; Zstandard Parquet occupied 369,683 bytes. Splitting this small Parquet dataset across 12 time partitions increased stored size to 494,446 bytes and increased median query time on this host. The result supports keeping small datasets together. The Spark report covers date pruning on a larger, differently distributed workload. [Layout timings and methodology](../reports/layout.json) · [Spark measurements](../reports/lakehouse.md)

Managed cost accounting should record actual Glue worker duration, warehouse RPU usage, Athena scanned bytes, storage days and requests, compute/DBU usage and transfer in the selected region. The datasets above were processed locally; they provide measured storage and compute duration, with no billed AWS or Databricks usage. No dollar savings are inferred.

The Glue job has a 20-minute timeout. Athena limits scan bytes per query. The optional warehouse uses bounded capacity and a daily usage action. Resource limits address particular services; they do not represent an account-wide spending cap. Set authorized budget alerts and monitor actual usage during any future run.

For teardown, stop the project jobs, detach consumers, destroy bundle-owned resources, terminate demonstration compute, and review the Terraform destroy plan. A nonempty versioned bucket is protected by default. Set `allow_demo_bucket_teardown` only for an explicitly disposable demonstration bucket after confirming its account, contents and retention requirements. Review residual log groups, manually created external Athena tables, state backups, ML artifacts, published reports and network dependencies.
