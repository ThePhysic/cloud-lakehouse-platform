"""Connect registration and checkpointed Avro-to-canonical Kafka delivery."""

from __future__ import annotations

import argparse
import io
import json
import os
import struct
import time
from datetime import UTC, datetime
from functools import lru_cache
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from contracts.events import FIELDS, ContractError, domain, event_id_for, instant, validate


def request(url, body=None, method=None):
    raw = json.dumps(body).encode() if body is not None else None
    with urlopen(
        Request(url, raw, {"Content-Type": "application/json"}, method=method), timeout=15
    ) as reply:
        content = reply.read()
        return json.loads(content) if content else None


def register(url):
    return request(
        f"{url}/connectors/p7-source/config",
        {
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "tasks.max": "1",
            "plugin.name": "pgoutput",
            "database.hostname": "postgres",
            "database.port": "5432",
            "database.user": "p7_capture",
            "database.password": "${env:P7_CDC_PASSWORD}",
            "database.dbname": "p7",
            "topic.prefix": "p7db",
            "slot.name": "p7_capture",
            "publication.name": "p7_capture",
            "publication.autocreate.mode": "disabled",
            "snapshot.mode": "initial",
            "table.include.list": ",".join(f"{domain(k)}.{k}" for k in FIELDS),
            "schema.name.adjustment.mode": "avro",
            "provide.transaction.metadata": "true",
            "heartbeat.interval.ms": "10000",
            "tombstones.on.delete": "true",
        },
        "PUT",
    )


def canonical(change):
    """Decode a full PostgreSQL row. Stable entity revisions survive snapshot, replay and restart."""
    kind = change["source"]["table"]
    op = change["op"]
    if kind not in FIELDS or op not in ("r", "c", "u", "d"):
        raise ContractError("unsupported_cdc_operation")
    data = change["before" if op == "d" else "after"]
    if not data:
        raise ContractError("missing_row_image")
    marker = data.get("delete_event")
    if marker:
        if op == "d":
            event = validate(json.loads(marker) if isinstance(marker, str) else marker)
            if (event["entity_type"], event["entity_id"], event["op"]) != (
                kind,
                data["id"],
                "delete",
            ):
                raise ContractError("delete_marker_identity")
            return event
        return None
    key, version = data["id"], data["entity_version"]
    if op == "d":
        occurred = (
            datetime.fromtimestamp(change["source"]["ts_ms"] / 1000, UTC)
            .isoformat()
            .replace("+00:00", "Z")
        )
        return validate(
            {
                "event_type": f"{kind}.delete",
                "event_id": event_id_for(kind, key, version + 1),
                "entity_type": kind,
                "entity_id": key,
                "entity_version": version + 1,
                "op": "delete",
                "schema_version": data["schema_version"],
                "source_system": f"pg.{domain(kind)}",
                "event_time": occurred,
                "ingested_at": occurred,
                "correlation_id": data["correlation_id"],
                "payload": {},
            }
        )

    def normalize(value):
        if isinstance(value, str):
            value = instant(value)
        if isinstance(value, datetime):
            return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
        return value

    payload = {
        field: normalize(data[field]) if dtype.startswith("time") else data[field]
        for field, dtype in FIELDS[kind].items()
    }
    if kind == "shipment" and data.get("service_level") is not None:
        payload["service_level"] = data["service_level"]
    return validate(
        {
            "event_type": f"{kind}.upsert",
            "event_id": data["event_id"],
            "entity_type": kind,
            "entity_id": key,
            "entity_version": version,
            "schema_version": data["schema_version"],
            "source_system": f"pg.{domain(kind)}",
            "event_time": normalize(data["event_time"]),
            "ingested_at": normalize(data["ingested_at"]),
            "op": "upsert",
            "correlation_id": data["correlation_id"],
            "payload": payload,
        }
    )


@lru_cache(maxsize=256)
def writer_schema(registry, schema_id):
    from fastavro import parse_schema

    try:
        value = request(f"{registry}/schemas/ids/{schema_id}")
        return parse_schema(json.loads(value["schema"]))
    except HTTPError as exc:
        if exc.code == 404:
            try:
                error = json.loads(exc.read())
            except ValueError:
                error = None
            if isinstance(error, dict) and error.get("error_code") == 40403:
                raise ContractError("unknown_avro_schema") from exc
        raise
    except (ValueError, TypeError, KeyError) as exc:
        # Registry/configuration failures are retryable at the source offset.
        raise RuntimeError("invalid_registry_response") from exc


def decode(wire, registry):
    from fastavro import schemaless_reader

    if len(wire) < 5 or wire[0] != 0:
        raise ContractError("unknown_avro_wire_format")
    schema = writer_schema(registry, struct.unpack(">I", wire[1:5])[0])
    data = io.BytesIO(wire[5:])
    try:
        result = schemaless_reader(data, schema)
    except (EOFError, ValueError, IndexError, OverflowError) as exc:
        raise ContractError("malformed_avro") from exc
    if data.read(1):
        raise ContractError("trailing_avro_data")
    return result


def bridge(broker, registry, group="p7-canonical-v1", idle_seconds=None):
    from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": broker,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "allow.auto.create.topics": False,
        }
    )
    producer = Producer({"bootstrap.servers": broker, "enable.idempotence": True, "acks": "all"})
    # Pattern subscription waits for newly observed source tables without creating empty topics.
    consumer.subscribe([r"^p7db\.(logistics|memberships)\..+$"])
    deadline = time.monotonic()
    counts = {"published": 0, "ignored_marker_or_tombstone": 0, "quarantined": 0}
    try:
        while idle_seconds is None or time.monotonic() - deadline < idle_seconds:
            batch = consumer.consume(256, timeout=1)
            # An empty regex subscription can occur before Connect creates its first source topic.
            batch = [
                m
                for m in batch
                if not (m.error() and m.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART)
            ]
            if not batch:
                continue
            deadline = time.monotonic()
            offsets, failures = {}, []

            def acknowledged(error, _message, delivery_failures=failures):
                if error:
                    delivery_failures.append(error)

            for message in batch:
                if message.error():
                    raise KafkaException(message.error())
                lineage = {
                    "topic": message.topic(),
                    "partition": message.partition(),
                    "offset": message.offset(),
                }
                offsets[(message.topic(), message.partition())] = message.offset() + 1
                try:
                    event = None
                    if message.value() is not None:
                        change = decode(message.value(), registry)
                        event = canonical(change)
                        lineage.update(
                            lsn=change["source"].get("lsn"),
                            tx_id=change["source"].get("txId"),
                            operation=change["op"],
                        )
                    if event is None:
                        counts["ignored_marker_or_tombstone"] += 1
                        continue
                    topic, key = "p7.events", f"{event['entity_type']}/{event['entity_id']}"
                    record = dict(event, provenance=lineage)
                    counts["published"] += 1
                except (ContractError, KeyError, TypeError, json.JSONDecodeError) as exc:
                    topic, key = "p7.quarantine", f"{message.topic()}/{message.partition()}"
                    code = str(exc) if isinstance(exc, ContractError) else "invalid_cdc_row"
                    record = {"reason": code, "provenance": lineage}
                    counts["quarantined"] += 1
                producer.produce(
                    topic,
                    key=key.encode(),
                    value=json.dumps(record).encode(),
                    on_delivery=acknowledged,
                )
            if producer.flush(30) or failures:
                raise RuntimeError("producer_delivery_failed; input offsets retained")
            committed = consumer.commit(
                offsets=[TopicPartition(t, p, off) for (t, p), off in offsets.items()],
                asynchronous=False,
            )
            if any(item.error for item in committed):
                raise RuntimeError("offset_commit_failed")
        return counts
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("register", "bridge"))
    parser.add_argument("--connect", default=os.getenv("P7_CONNECT", "http://127.0.0.1:18083"))
    parser.add_argument("--registry", default=os.getenv("P7_REGISTRY", "http://127.0.0.1:18081"))
    parser.add_argument("--broker", default=os.getenv("P7_KAFKA", "127.0.0.1:19092"))
    parser.add_argument("--idle-seconds", type=int)
    args = parser.parse_args()
    if args.action == "register":
        register(args.connect)
    else:
        print(json.dumps(bridge(args.broker, args.registry, idle_seconds=args.idle_seconds)))
