"""Explicit managed execution entry points used by the manually triggered Airflow DAG."""

import argparse
import hashlib
import json
import os
import re
import time
from datetime import date, timedelta
from pathlib import Path

import boto3

from cloud.manifests import identity, read_json


def wait_until(poll, pending, success, timeout, interval=5):
    deadline = time.monotonic() + timeout
    while True:
        status = poll()
        if status == success:
            return
        if status not in pending:
            raise RuntimeError(f"Managed execution ended with state {status}")
        if time.monotonic() >= deadline:
            raise TimeoutError("Managed execution exceeded its observation window")
        time.sleep(interval)


def receipt_info(day, digest):
    if not re.fullmatch("[a-f0-9]{64}", digest):
        raise ValueError("Invalid source digest")
    bucket = os.environ["P7_BUCKET"]
    key = f"receipts/{day}/{digest}.json"
    s3 = boto3.client("s3")
    receipt = read_json(s3, bucket, key)
    if identity(receipt) != digest or receipt["as_of"] != day.isoformat():
        raise ValueError("Source receipt disagrees with interval")
    revision = os.environ["P7_REVISION"]
    if not re.fullmatch("[a-f0-9]{64}", revision):
        raise ValueError("Use the Terraform transform_revision output")
    release = hashlib.sha256(f"{digest}/{revision}".encode()).hexdigest()
    return s3, bucket, key, receipt, release


def prepare(day, digest):
    from botocore.exceptions import ClientError

    s3, bucket, key, _, release = receipt_info(day, digest)
    try:
        s3.head_object(Bucket=bucket, Key=f"exports/{release}.manifest")
        return
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {"404", "NoSuchKey", "NotFound"}:
            raise
    glue = boto3.client("glue")
    job = os.environ["P7_GLUE_JOB"]
    deployed = glue.get_job(JobName=job)["Job"]["DefaultArguments"]
    if (
        deployed.get("--revision") != os.environ["P7_REVISION"]
        or deployed.get("--bucket") != bucket
    ):
        raise ValueError("Deployed job differs from the requested transform revision or bucket")
    active_states = {"STARTING", "RUNNING", "STOPPING", "WAITING"}
    args = {"--receipt": key, "--revision": os.environ["P7_REVISION"], "--bucket": bucket}
    recent = glue.get_job_runs(JobName=job, MaxResults=50)["JobRuns"]
    active = next(
        (r for r in recent if r.get("Arguments") == args and r["JobRunState"] in active_states),
        None,
    )
    run_id = active["Id"] if active else glue.start_job_run(JobName=job, Arguments=args)["JobRunId"]
    wait_until(
        lambda: glue.get_job_run(JobName=job, RunId=run_id)["JobRun"]["JobRunState"],
        active_states,
        "SUCCEEDED",
        1500,
    )
    s3.head_object(Bucket=bucket, Key=f"exports/{release}.manifest")


def check_athena(day, digest):
    s3, bucket, _, receipt, release = receipt_info(day, digest)
    obj = s3.get_object(Bucket=bucket, Key=f"exports/{release}.manifest")
    with obj["Body"] as body:
        entries = json.load(body)["entries"]
    locations = {entry["url"].rsplit("/", 1)[0] for entry in entries}
    if len(locations) != 1:
        raise ValueError("Expected one immutable successful Glue attempt")
    location = locations.pop()
    if not re.fullmatch(
        rf"s3://{re.escape(bucket)}/prepared/{release}/[A-Za-z0-9_-]+/data", location
    ):
        raise ValueError("Unexpected prepared data prefix")
    database, workgroup = os.environ["P7_GLUE_DATABASE"], os.environ["P7_ATHENA_WORKGROUP"]
    client = boto3.client("athena")
    table = "delivery_" + hashlib.sha256(location.encode()).hexdigest()
    ddl = (
        f"CREATE EXTERNAL TABLE IF NOT EXISTS {table} (event_id string,event_type string,source_system string,"
        "schema_version int,entity_type string,entity_id string,entity_version bigint,event_time timestamp,"
        "ingested_at timestamp,correlation_id string,op string,payload_json string) "
        f"STORED AS PARQUET LOCATION '{location}/'"
    )

    def execute(query):
        result = client.start_query_execution(
            QueryString=query, QueryExecutionContext={"Database": database}, WorkGroup=workgroup
        )["QueryExecutionId"]
        try:
            wait_until(
                lambda: client.get_query_execution(QueryExecutionId=result)["QueryExecution"][
                    "Status"
                ]["State"],
                {"RUNNING", "QUEUED"},
                "SUCCEEDED",
                180,
            )
        except TimeoutError:
            client.stop_query_execution(QueryExecutionId=result)
            raise
        return result

    execute(ddl)
    query = execute(f"SELECT count(*), count(distinct event_id) FROM {table}")
    counts = client.get_query_results(QueryExecutionId=query)["ResultSet"]["Rows"][1]["Data"]
    if int(counts[0]["VarCharValue"]) != receipt["rows"]:
        raise ValueError("Athena row count disagrees with the source")
    stats = client.get_query_execution(QueryExecutionId=query)["QueryExecution"]["Statistics"]
    print(
        json.dumps(
            {
                "query": query,
                "input_rows": receipt["rows"],
                "unique_events": int(counts[1]["VarCharValue"]),
                "bytes_scanned": stats.get("DataScannedInBytes"),
                "engine_ms": stats.get("EngineExecutionTimeInMillis"),
            }
        )
    )


def warehouse(day, digest, oracle):
    import subprocess
    import sys

    _, bucket, _, _, release = receipt_info(day, digest)
    subprocess.run(
        [
            sys.executable,
            "-m",
            "warehouse.redshift.load",
            "--manifest",
            f"s3://{bucket}/exports/{release}.manifest",
            "--batch-id",
            release,
            "--as-of",
            day.isoformat(),
            "--oracle",
            str(oracle),
        ],
        check=True,
    )


def databricks_run(day, digest, invocation, attempt):
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.errors import OperationFailed
    from databricks.sdk.service.jobs import RunLifeCycleState, RunResultState

    if not re.fullmatch("[a-f0-9]{64}", digest) or not invocation or attempt < 1:
        raise ValueError("Expected a source digest, run identifier and positive attempt")
    job = int(os.environ["P7_DATABRICKS_JOB"])
    cutoff = f"{day.isoformat()}T23:59:59.999999Z"
    path = os.environ["P7_CONTROLS_VOLUME"].rstrip("/") + f"/{day}/{digest}/oracle.json"
    job_params = {"cutoff": cutoff, "controls_path": path}
    jobs = WorkspaceClient().jobs
    for number in range(1, attempt + 1):
        key = hashlib.sha256(
            json.dumps([job, day.isoformat(), digest, path, invocation, number]).encode()
        ).hexdigest()
        run = jobs.run_now(job_id=job, job_parameters=job_params, idempotency_token=key)
        try:
            result = run.result(timeout=timedelta(minutes=50))
        except OperationFailed:
            result = jobs.get_run(run_id=run.run_id)
            if result.state.life_cycle_state != RunLifeCycleState.INTERNAL_ERROR:
                raise
        if result.state.result_state == RunResultState.SUCCESS:
            print(json.dumps({"run_id": result.run_id, "cutoff": cutoff}))
            return
    raise RuntimeError(f"Databricks run {result.run_id} ended with {result.state.result_state}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare", "check_athena", "warehouse", "databricks"])
    parser.add_argument("--day", type=date.fromisoformat, required=True)
    parser.add_argument("--digest", required=True)
    parser.add_argument("--oracle", type=Path)
    parser.add_argument("--invocation", default="manual")
    parser.add_argument("--attempt", type=int, default=1)
    args = parser.parse_args()
    if args.action == "warehouse":
        if not args.oracle:
            parser.error("warehouse requires trusted source --oracle")
        warehouse(args.day, args.digest, args.oracle)
    elif args.action == "databricks":
        databricks_run(args.day, args.digest, args.invocation, args.attempt)
    else:
        {"prepare": prepare, "check_athena": check_athena}[args.action](args.day, args.digest)
