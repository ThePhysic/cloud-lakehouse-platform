"""Run on AWS Glue. Write validated Redshift-compatible Parquet and a COPY manifest."""

import hashlib
import json
import re
import sys

from contracts.events import ContractError, instant, validate

COLUMNS = (
    "event_id",
    "event_type",
    "source_system",
    "schema_version",
    "entity_type",
    "entity_id",
    "entity_version",
    "event_time",
    "ingested_at",
    "correlation_id",
    "op",
    "payload_json",
)
SCHEMA = (
    "event_id string, event_type string, source_system string, schema_version int, entity_type string, "
    "entity_id string, entity_version long, event_time timestamp, ingested_at timestamp, "
    "correlation_id string, op string, payload_json string"
)


def normalize(line):
    try:
        event = validate(json.loads(line))
        record = dict(
            event,
            event_time=instant(event["event_time"]),
            ingested_at=instant(event["ingested_at"]),
            payload_json=json.dumps(
                event["payload"],
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ),
        )
        return True, tuple(record[k] for k in COLUMNS)
    except (ValueError, TypeError, RecursionError) as exc:
        code = str(exc) if isinstance(exc, ContractError) else "invalid_json"
        return False, (hashlib.sha256(line.encode()).hexdigest(), code)


def write_parquet(spark, input_uri, output_uri, quarantine_uri, expected_rows):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    records = spark.read.text(input_uri).rdd.map(lambda r: normalize(r.value)).cache()
    try:
        if records.count() != expected_rows:
            raise ValueError("Input row count differs from delivery")
        invalid = records.filter(lambda r: not r[0]).values()
        if invalid.take(1):
            spark.createDataFrame(invalid, "record_sha256 string, reason string").write.parquet(
                quarantine_uri
            )
            raise ValueError(
                "Quarantined invalid delivery. See the job-specific quarantine prefix."
            )
        spark.createDataFrame(records.values(), SCHEMA).write.parquet(output_uri)
    finally:
        records.unpersist()


def run():
    import boto3
    from awsglue.utils import getResolvedOptions
    from pyspark.sql import SparkSession
    from cloud.manifests import identity, put_once, read_json

    # Glue adds its reserved JOB_RUN_ID while parsing application arguments.
    args = getResolvedOptions(sys.argv, ["bucket", "receipt", "revision"])
    bucket, receipt, revision = args["bucket"], args["receipt"], args["revision"]
    if not re.fullmatch(r"receipts/\d{4}-\d{2}-\d{2}/[a-f0-9]{64}\.json", receipt):
        raise ValueError("Invalid receipt path")
    s3 = boto3.client("s3")
    manifest = read_json(s3, bucket, receipt)
    digest = identity(manifest)
    if receipt != f"receipts/{manifest['as_of']}/{digest}.json":
        raise ValueError("Receipt mismatch")
    release = hashlib.sha256(f"{digest}/{revision}".encode()).hexdigest()
    root = f"prepared/{release}/{args['JOB_RUN_ID']}"
    spark = SparkSession.builder.getOrCreate()
    write_parquet(
        spark,
        f"s3://{bucket}/{manifest['key']}",
        f"s3://{bucket}/{root}/data",
        f"s3://{bucket}/quarantine/{release}/{args['JOB_RUN_ID']}",
        manifest["rows"],
    )
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=root + "/data/")
    entries = [
        {
            "url": f"s3://{bucket}/{obj['Key']}",
            "mandatory": True,
            "meta": {"content_length": obj["Size"]},
        }
        for page in pages
        for obj in page.get("Contents", [])
        if obj["Key"].endswith(".parquet")
    ]
    if not entries:
        raise RuntimeError("No Parquet files were materialized")
    # Competing retries write private attempt directories; the first complete manifest wins.
    result = f"exports/{release}.manifest"
    put_once(s3, bucket, result, json.dumps({"entries": entries}).encode())
    print(
        json.dumps(
            {
                "input": digest,
                "revision": revision,
                "manifest": f"s3://{bucket}/{result}",
                "rows": manifest["rows"],
            }
        )
    )


if __name__ == "__main__":
    run()
