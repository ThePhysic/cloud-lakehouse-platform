"""Exercise a January snapshot, PostgreSQL WAL changes, Avro conversion, replay and reconstruction."""

import argparse
import json
import os
import time
from collections import Counter
from http.client import RemoteDisconnected
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError, URLError
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from ingestion.cdc import bridge, register, request
from sources.database import apply_event, connect, initialize, snapshot


def read(path):
    with Path(path).open(encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def topic_snapshot(broker, topic):
    client = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": f"p7-audit-{uuid4()}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "allow.auto.create.topics": False,
        }
    )
    try:
        metadata = client.list_topics(topic, timeout=15).topics[topic]
        if metadata.error:
            raise KafkaException(metadata.error)
        partitions = list(metadata.partitions)
        offsets = {
            i: client.get_watermark_offsets(TopicPartition(topic, i), timeout=10)
            for i in partitions
        }
        client.assign([TopicPartition(topic, i, bounds[0]) for i, bounds in offsets.items()])
        pending = {i for i, (low, high) in offsets.items() if low < high}
        result = []
        deadline = time.monotonic() + 90
        while pending:
            if time.monotonic() > deadline:
                raise TimeoutError("audit consumer failed to reach captured end offsets")
            for record in client.consume(256, timeout=1):
                partition = record.partition()
                if record.error() and record.error().code() == KafkaError._PARTITION_EOF:
                    if record.offset() >= offsets[partition][1]:
                        pending.discard(partition)
                    continue
                if record.error():
                    raise KafkaException(record.error())
                if record.offset() < offsets[partition][1]:
                    result.append(json.loads(record.value()))
                if record.offset() + 1 >= offsets[partition][1]:
                    pending.discard(partition)
        return result
    finally:
        client.close()


def verify_registry(registry):
    subject = "p7-contract-probe-payment-v1-value"
    schema = {
        "type": "record",
        "name": "Payment",
        "fields": [{"name": "amount_cents", "type": "long"}],
    }
    request(f"{registry}/config/{subject}", {"compatibility": "BACKWARD_TRANSITIVE"}, "PUT")
    request(f"{registry}/subjects/{subject}/versions", {"schema": json.dumps(schema)}, "POST")

    def compatible(fields):
        candidate = dict(schema, fields=fields)
        return request(
            f"{registry}/compatibility/subjects/{subject}/versions/latest",
            {"schema": json.dumps(candidate)},
            "POST",
        )["is_compatible"]

    optional = [*schema["fields"], {"name": "memo", "type": ["null", "string"], "default": None}]
    required = [*schema["fields"], {"name": "memo", "type": "string"}]
    result = {
        "optional_addition": compatible(optional),
        "required_addition": compatible(required),
        "money_type_change": compatible([{"name": "amount_cents", "type": "string"}]),
    }
    if result != {
        "optional_addition": True,
        "required_addition": False,
        "money_type_change": False,
    }:
        raise AssertionError(result)
    return result


def audit(fixtures, broker, connect_url, registry):
    expected_snapshot = read(fixtures / "snapshot.jsonl")
    expected_events = read(fixtures / "events.jsonl")
    expected_current = read(fixtures / "authoritative.jsonl")

    def indexed(rows):
        return {(r["entity_type"], r["entity_id"]): r for r in rows}

    def database_snapshot():
        with connect() as db, TemporaryDirectory() as run:
            p = Path(run) / "snapshot.jsonl"
            snapshot(db, p)
            return indexed(read(p))

    with connect() as db:
        initialize(db)
    existing = database_snapshot()
    resumed = existing == indexed(expected_current)
    if not resumed:
        if existing and existing != indexed(expected_snapshot):
            raise ValueError(
                "P7 source contains unrelated data; select a new Compose project volume."
            )
        with connect() as db:
            for row in expected_snapshot:
                apply_event(db, row)
    start = time.monotonic()
    admin = AdminClient({"bootstrap.servers": broker})
    for future in admin.create_topics(
        [NewTopic(t, 3, 1) for t in ("p7.events", "p7.quarantine")]
    ).values():
        try:
            future.result(20)
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    ready_by = time.monotonic() + 180
    while True:
        try:
            request(f"{connect_url}/")
            break
        except (URLError, RemoteDisconnected, TimeoutError):
            if time.monotonic() >= ready_by:
                raise
            time.sleep(2)
    register(connect_url)

    # Connect may report RUNNING while its snapshot is still being delivered.
    def catch_up(expected):
        deadline = time.monotonic() + 240
        while time.monotonic() < deadline:
            try:
                status = request(f"{connect_url}/connectors/p7-source/status")
            except HTTPError as exc:
                if exc.code != 404:
                    raise
                time.sleep(1)
                continue
            if any(t["state"] == "FAILED" for t in status["tasks"]):
                raise RuntimeError("Debezium task FAILED; inspect its status")
            bridge(broker, registry, idle_seconds=8)
            rows = topic_snapshot(broker, "p7.events")
            if {r["event_id"] for r in rows} == expected:
                return rows
        raise TimeoutError("CDC event set did not match source IDs by deadline")

    snapshot_seconds = None
    if not resumed:
        catch_up({r["event_id"] for r in expected_snapshot})
        snapshot_seconds = round(time.monotonic() - start, 3)
    change_start = time.monotonic()
    with connect() as db:
        applied = sum(apply_event(db, row) for row in read(fixtures / "changes.jsonl"))
    records = catch_up({r["event_id"] for r in expected_events})
    change_seconds = time.monotonic() - change_start
    operations = Counter()
    rebuilt, expected_by_id = {}, {e["event_id"]: e for e in expected_events}
    for row in records:
        lineage = row.pop("provenance")
        operations[lineage["operation"]] += 1
        if row != expected_by_id[row["event_id"]]:
            raise AssertionError(f"CDC payload differs from source fixture: {row['event_id']}")
        key = (row["entity_type"], row["entity_id"])
        if key not in rebuilt or row["entity_version"] > rebuilt[key]["entity_version"]:
            rebuilt[key] = row
    current = {k: v for k, v in rebuilt.items() if v["op"] != "delete"}
    if current != database_snapshot() or current != indexed(expected_current):
        raise AssertionError("rebuilt CDC state failed independent source reconstruction")
    if topic_snapshot(broker, "p7.quarantine"):
        raise AssertionError("valid business records reached quarantine")
    restart_counts = bridge(broker, registry, idle_seconds=8)
    if any(restart_counts.values()):
        raise AssertionError("committed end offsets unexpectedly replayed")
    return {
        "mode": "verify_existing" if resumed else "snapshot_and_stream",
        "snapshot_events": operations["r"],
        "unique_business_events": len(expected_by_id),
        "changes_applied": applied,
        "current_records": len(current),
        "operations": dict(operations),
        "postgres_snapshot_equal": True,
        "authoritative_fixture_equal": True,
        "resumed_input_records": 0,
        "registry_compatibility": verify_registry(registry),
        "snapshot_seconds": snapshot_seconds,
        "changes_seconds": round(change_seconds, 3),
        "synthetic": True,
        "kafka_partitions": 3,
        "versions": {
            "PostgreSQL": "16.10",
            "Confluent Platform": "7.7.7",
            "Debezium": "2.7.3.Final",
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixtures", type=Path)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    report = audit(
        args.fixtures,
        os.getenv("P7_KAFKA", "127.0.0.1:19092"),
        os.getenv("P7_CONNECT", "http://127.0.0.1:18083"),
        os.getenv("P7_REGISTRY", "http://127.0.0.1:18081"),
    )
    args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report))
