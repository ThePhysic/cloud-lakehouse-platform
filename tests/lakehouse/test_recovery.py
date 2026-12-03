"""Exercise real file micro-batches, Delta transactions, state and a failed financial release."""

import json
import os
from pathlib import Path
from time import perf_counter

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")
from pyspark.errors import StreamingQueryException
from pyspark.sql import functions as F

from contracts.controls import control_digest
from lakehouse.products import publish
from lakehouse.runtime import session
from lakehouse.stream import process
from sources.generate import AS_OF, generate


def land(path, name, events):
    tmp = path.parent / (name + ".tmp")
    tmp.write_text("".join(json.dumps(event) + "\n" for event in events))
    tmp.replace(path / (name + ".jsonl"))


def test_state_recovery_and_gated_correction(tmp_path, monkeypatch):
    def crash_first_worker(items):
        from pyspark import TaskContext

        context = TaskContext.get()
        if context.partitionId() == 0 and context.attemptNumber() == 0:
            os._exit(23)  # Terminate this disposable worker. Spark reruns its partition.
        for item in items:
            yield item, context.attemptNumber()

    monkeypatch.setenv("P7_SPARK_MASTER", "local[2,2]")
    spark = session("P7 recovery and publication")
    root = str(tmp_path / "lake")
    landing = tmp_path / "input"
    landing.mkdir()
    oracle = generate(tmp_path / "source", scale=8)
    rows = [
        json.loads(line) for line in (tmp_path / "source/events.jsonl").read_text().splitlines()
    ]
    authoritative = [
        json.loads(line)
        for line in (tmp_path / "source/authoritative.jsonl").read_text().splitlines()
    ]

    def read(rel):
        return spark.read.format("delta").load(root + "/" + rel)

    try:
        retried = (
            spark.sparkContext.parallelize(range(24), 2).mapPartitions(crash_first_worker).collect()
        )
        assert sorted(value for value, _ in retried) == list(range(24))
        assert max(attempt for _, attempt in retried) == 1
        # Two trigger boundaries establish the watermark before a genuinely late
        # replay. The file source and Kafka source use identical downstream logic.
        land(landing, "001", rows)
        start = perf_counter()
        with pytest.raises(StreamingQueryException, match="Injected interruption"):
            process(spark, root, input_path=str(landing), fail_after_history=True)
        restart = perf_counter()
        process(spark, root, input_path=str(landing))
        recovery_seconds = perf_counter() - restart
        release1 = publish(spark, root, AS_OF, oracle)
        [metadata_file] = (Path(release1["export"]) / "release_metadata").glob("part-*.json")
        assert json.loads(metadata_file.read_text()) == release1
        assert release1["control_digest"] == control_digest(oracle)
        current = read("silver/current").where("op='upsert'")
        expected = {
            (r["entity_type"], r["entity_id"], r["entity_version"], r["event_id"]): {
                k: None if v is None else str(v) for k, v in r["payload"].items()
            }
            for r in authoritative
        }
        actual = {
            tuple(r[:4]): r.payload
            for r in current.select(
                "entity_type", "entity_id", "entity_version", "event_id", "payload"
            ).collect()
        }
        assert actual == expected
        assert len(expected) == current.count()
        # A late delivered correction changes shipment state but does not enter
        # the provisional low-latency feed. Its delivery classification stays fixed.
        shipment = min(
            (
                r
                for r in authoritative
                if r["entity_type"] == "shipment" and r["payload"]["status"] == "delivered"
            ),
            key=lambda r: r["event_time"],
        )
        correction = dict(
            shipment,
            event_id="late-shipment",
            entity_version=shipment["entity_version"] + 1,
            payload=dict(shipment["payload"], cost_cents=shipment["payload"]["cost_cents"] + 5),
        )
        malformed = dict(rows[0], schema_version=99)
        # The valid discrepancy changes a financial balance without violating a
        # relational constraint. The independent transaction ledger must catch it.
        invoice = next(r for r in authoritative if r["entity_type"] == "invoice")
        wrong = dict(
            invoice,
            entity_version=invoice["entity_version"] + 1,
            event_id="incorrect-amount",
            payload=dict(invoice["payload"], amount_cents=invoice["payload"]["amount_cents"] + 7),
        )
        land(landing, "002", [correction, shipment, wrong, malformed])
        progress = process(spark, root, input_path=str(landing))
        with pytest.raises(ValueError, match="differ from oracle"):
            publish(spark, root, AS_OF, oracle)
        assert read("publications").count() == 1
        assert read("quarantine").where("rule='unsupported_schema_version'").count() == 1
        assert read("silver/current").where(F.col("event_id") == "late-shipment").count() == 1
        assert read("operational/shipment_events").where("event_id='late-shipment'").count() == 0
        fixed = dict(
            invoice, entity_version=wrong["entity_version"] + 1, event_id="corrected-amount"
        )
        land(landing, "003", [fixed, fixed, wrong])
        process(spark, root, input_path=str(landing))
        release2 = publish(spark, root, AS_OF, oracle)
        assert release1["history_version"] < release2["history_version"]
        assert read("publications").count() == 2
        before = read("silver/history").count()
        process(spark, root, input_path=str(landing))
        assert read("silver/history").count() == before
        states = [s for p in progress["operational"] for s in p.get("stateOperators", [])]
        assert sum(s["numRowsDroppedByWatermark"] for s in states) >= 1
        if os.getenv("P7_SPARK_EVIDENCE"):
            result = {
                "engine": spark.version,
                "master": spark.sparkContext.master,
                "input": "file stream",
                "seed": oracle["seed"],
                "scale": oracle["scale"],
                "authoritative_entities": len(expected),
                "worker_partition_attempts": sorted({a for _, a in retried}),
                "all_source_payloads_equal": actual == expected,
                "shipments": oracle["shipment_count"],
                "on_time": oracle["on_time_count"],
                "expected_outstanding_cents": oracle["outstanding_cents"],
                "history_rows": before,
                "failed_publication_visible": False,
                "published_releases": 2,
                "late_rows_dropped_from_live": sum(s["numRowsDroppedByWatermark"] for s in states),
                "state_rows_per_batch": [s["numRowsTotal"] for s in states],
                "microbatch_ms": [p["batchDuration"] for p in progress["operational"]],
                "restart_to_caught_up_seconds": round(recovery_seconds, 3),
                "experiment_seconds": round(perf_counter() - start, 3),
            }
            Path(os.environ["P7_SPARK_EVIDENCE"]).write_text(json.dumps(result, indent=2) + "\n")
    finally:
        spark.stop()
