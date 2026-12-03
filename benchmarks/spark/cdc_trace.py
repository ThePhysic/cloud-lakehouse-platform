"""Audit a Kafka-backed Delta release against a separately extracted source snapshot."""

import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from contracts.events import validate
from lakehouse.records import as_of, canonical_payload
from lakehouse.runtime import session


def audit(spark, root, snapshot, progress):
    expected = {}
    with snapshot.open(encoding="utf-8") as handle:
        for line in handle:
            r = validate(json.loads(line))
            key = (r["source_system"], r["entity_type"], r["entity_id"])
            if key in expected:
                raise ValueError("Source snapshot contains a duplicate business identity")
            expected[key] = (
                r["entity_version"],
                {k: None if v is None else str(v) for k, v in r["payload"].items()},
            )
    current = (
        spark.read.format("delta")
        .load(root + "/silver/current")
        .where("op='upsert'")
        .withColumn("payload", canonical_payload())
    )
    records = current.select(
        "source_system", "entity_type", "entity_id", "entity_version", "payload"
    ).collect()
    observed = {tuple(row[:3]): (row.entity_version, row.payload) for row in records}
    if observed != expected or len(records) != len(expected):
        raise ValueError("CDC state differs from a clean source reconstruction")
    bronze = spark.read.format("delta").load(root + "/bronze/events")
    origins = bronze.select(F.split("origin", ":")[0].alias("topic")).distinct().collect()
    if {r.topic for r in origins} != {"p7.events"}:
        raise ValueError("The supplied lake contains a source other than the canonical Kafka topic")
    release = (
        spark.read.format("delta")
        .load(root + "/publications")
        .orderBy(
            F.col("cutoff").cast("timestamp").desc(),
            F.desc("history_version"),
            F.desc("published_at"),
            "release",
        )
        .first()
    )
    balances = (
        spark.read.format("delta")
        .load(root + "/gold/receivables")
        .where(F.col("release") == release.release)
    )
    pinned = (
        spark.read.format("delta")
        .option("versionAsOf", release.history_version)
        .load(root + "/silver/history")
    )
    invoice_origins = (
        as_of(pinned, release.cutoff)
        .where("entity_type='invoice'")
        .join(balances, F.col("entity_id") == F.col("invoice_id"))
        .select(
            "origin", "event_id", "entity_id", "entity_version", "currency", "outstanding_cents"
        )
    )
    sample = (
        invoice_origins.join(
            bronze.where("valid AND issue IS NULL").select(
                "origin",
                "event_id",
                F.get_json_object("value", "$.provenance").alias("source_provenance"),
            ),
            ["origin", "event_id"],
        )
        .orderBy("entity_id")
        .first()
    )
    if sample is None:
        raise ValueError(
            "Published invoice has no matching Silver revision and Bronze source origin"
        )
    provenance = json.loads(sample.source_provenance or "{}")
    if not {"topic", "partition", "offset", "lsn", "operation"} <= provenance.keys():
        raise ValueError("Sample invoice lacks a traceable source change position")
    ops = spark.read.format("delta").load(root + "/operational/shipment_events")
    lag = ops.agg(
        F.expr("percentile_approx(unix_millis(visible_at)-unix_millis(landed_at),0.95)").alias(
            "p95"
        )
    ).first()
    batches = progress["bronze"]
    return {
        "spark": spark.version,
        "master": spark.sparkContext.master,
        "source": "Kafka p7.events",
        "authoritative_live_entities": len(expected),
        "all_source_payloads_equal": True,
        "bronze_observations": bronze.count(),
        "export_release": release.release,
        "business_cutoff": release.cutoff,
        "silver_history_version": release.history_version,
        "quarantined": spark.read.format("delta").load(root + "/quarantine").count(),
        "kafka_batches": [
            {
                "rows": p["numInputRows"],
                "milliseconds": p["batchDuration"],
                "end_offset": p["sources"][0]["endOffset"],
                "backlog": p["sources"][0].get("metrics", {}).get("maxOffsetsBehindLatest"),
            }
            for p in batches
            if p["numInputRows"]
        ],
        "landing_to_live_p95_ms": lag.p95,
        "sample_invoice": {
            **sample.asDict(),
            "source_provenance": provenance,
            "outstanding_cents": int(sample.outstanding_cents),
        },
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--lake", required=True)
    cli.add_argument("--snapshot", type=Path, required=True)
    cli.add_argument("--progress", type=Path, required=True)
    cli.add_argument("--output", type=Path, required=True)
    args = cli.parse_args()
    spark = session("P7 Kafka source and release audit")
    try:
        result = audit(spark, args.lake, args.snapshot, json.loads(args.progress.read_text()))
        args.output.write_text(json.dumps(result, indent=2, default=str) + "\n")
    finally:
        spark.stop()
