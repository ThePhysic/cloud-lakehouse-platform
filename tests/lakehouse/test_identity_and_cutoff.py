import json

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")
from pyspark.sql import functions as F

from lakehouse.products import products, publish
from lakehouse.records import as_of, decode
from lakehouse.runtime import session
from lakehouse.stream import apply_changes, process
from sources.generate import AS_OF, generate


@pytest.fixture(scope="module")
def spark():
    engine = session("P7 identity and cutoff regression")
    yield engine
    engine.stop()


def decoded(spark, rows):
    raw = spark.createDataFrame(
        [(json.dumps(r), "test") for r in rows], "value string, origin string"
    )
    return decode(raw).drop("value", "valid").withColumn("landed_at", F.current_timestamp())


def test_revision_and_event_id_are_immutable_across_replay(spark, tmp_path):
    generate(tmp_path / "source", scale=2)
    original = next(
        r
        for r in map(json.loads, (tmp_path / "source/events.jsonl").read_text().splitlines())
        if r["entity_type"] == "shipment"
    )
    original["event_time"] = "2025-01-01T00:00:00.000001Z"
    root = str(tmp_path / "lake")
    apply_changes(decoded(spark, [original]), root)
    replay = dict(
        original, provenance={"offset": 200}, payload=dict(reversed(original["payload"].items()))
    )
    replay["payload"]["promised_at"] = replay["payload"]["promised_at"].replace("Z", ".000+00:00")
    apply_changes(decoded(spark, [replay, original]), root)
    changed = [
        dict(original, entity_id="reused-identity", entity_version=9),
        dict(original, event_id="same-revision-new-id"),
        dict(original, event_time="2025-01-01T00:00:00.000002Z"),
        dict(original, ingested_at="2025-01-01T00:00:00.123456Z"),
    ]
    for contradiction in changed:
        with pytest.raises(ValueError, match="Conflicting event ID or entity version"):
            apply_changes(decoded(spark, [contradiction]), root)
    fresh = dict(original, entity_id="new-entity", event_id="new-event")
    with pytest.raises(ValueError, match="Conflicting event ID or entity version"):
        apply_changes(decoded(spark, [fresh, dict(fresh, correlation_id="rewritten")]), root)
    for table in ("history", "current"):
        retained = spark.read.format("delta").load(root + "/silver/" + table).collect()
        assert [r.event_id for r in retained] == [original["event_id"]]


def test_business_cutoff_and_invoice_relationships(spark, tmp_path):
    generate(tmp_path / "source", scale=2)
    records = [
        json.loads(line)
        for line in (tmp_path / "source/authoritative.jsonl").read_text().splitlines()
    ]
    shipment = next(row for row in records if row["entity_type"] == "shipment")
    invoice = next(row for row in records if row["entity_type"] == "invoice")
    cutoff = "2025-03-31T23:59:59.999999Z"
    future = "2025-04-01T00:00:00Z"
    base = dict(shipment, event_time=cutoff, ingested_at=cutoff)
    dispatched = dict(
        base,
        payload=dict(
            base["payload"],
            dispatched_at=cutoff,
            promised_at=future,
            delivered_at=future,
            status="delivered",
        ),
    )
    scheduled = dict(
        dispatched, entity_id="future", payload=dict(dispatched["payload"], dispatched_at=future)
    )
    issued = dict(
        invoice,
        payload=dict(
            invoice["payload"], shipment_id=shipment["entity_id"], customer_id="incorrect"
        ),
    )
    orphan = dict(issued, entity_id="orphan", payload=dict(issued["payload"], shipment_id="future"))
    legitimate = dict(
        issued,
        entity_id="valid",
        payload=dict(
            issued["payload"],
            customer_id=shipment["payload"]["customer_id"],
            amount_cents=0,
            issued_at=cutoff,
            due_at=cutoff,
        ),
    )
    separate_source = dict(
        dispatched, entity_id="external-shipment", source_system="partner.freight"
    )
    zero_payment = next(row for row in records if row["entity_type"] == "payment")
    zero_payment = dict(zero_payment, payload=dict(zero_payment["payload"], amount_cents=0))
    paid = dict(
        zero_payment,
        entity_id="paid",
        payload=dict(zero_payment["payload"], amount_cents=1, received_at=cutoff),
    )
    allocated = next(row for row in records if row["entity_type"] == "allocation")
    allocated = dict(
        allocated,
        payload=dict(allocated["payload"], payment_id="paid", invoice_id="valid", amount_cents=1),
    )
    adjustment = dict(
        allocated,
        entity_type="adjustment",
        entity_id="credit",
        payload={"effective_at": "2025-03-01T00:00:00Z", "amount_cents": 1, "invoice_id": "valid"},
    )
    state = as_of(
        decoded(
            spark,
            [
                dispatched,
                scheduled,
                separate_source,
                issued,
                orphan,
                legitimate,
                zero_payment,
                paid,
                allocated,
                adjustment,
            ],
        ),
        cutoff,
    )
    counts, _, errors, _ = products(state, cutoff)
    assert tuple(counts.first()) == (2, 0, 0)
    assert {(r.entity_id, r.rule) for r in errors.collect()} == {
        (invoice["entity_id"], "unmatched_invoice_shipment_or_customer"),
        ("orphan", "unmatched_invoice_shipment_or_customer"),
        (allocated["entity_id"], "premature_allocation"),
        ("credit", "premature_adjustment"),
    }


def test_conflicting_source_owner_survives_deletion(spark, tmp_path):
    output = tmp_path / "source"
    oracle = generate(output, scale=2)
    original = next(
        r
        for r in map(json.loads, (output / "events.jsonl").read_text().splitlines())
        if r["entity_type"] == "shipment"
    )
    alternate = dict(original, source_system="external", event_id="external-event")
    tombstone = dict(
        alternate,
        event_id="external-delete",
        entity_version=99,
        event_type="shipment.delete",
        op="delete",
        payload={},
    )
    root = str(tmp_path / "lake")
    decoded(spark, [original, alternate, tombstone]).write.format("delta").save(
        root + "/silver/history"
    )
    with pytest.raises(ValueError, match="Multiple source owners"):
        publish(spark, root, AS_OF, oracle)
    assert not (tmp_path / "lake/publications").exists()


def test_startup_failure_stops_owned_streams(spark, tmp_path, monkeypatch):
    def fail(*args):
        raise RuntimeError("Injected downstream startup failure")

    monkeypatch.setattr("lakehouse.stream.delta_stream", fail)
    input_dir = tmp_path / "input"
    input_dir.mkdir()
    with pytest.raises(RuntimeError, match="startup failure"):
        process(spark, str(tmp_path / "lake"), input_path=str(input_dir), continuous=True)
    assert not spark.streams.active


def test_inconsistent_controls_are_rejected_before_publication():
    controls = {"as_of": AS_OF, "invoice_balances_cents": {"I0": 7}, "outstanding_cents": 9}
    with pytest.raises(ValueError, match="outstanding total"):
        publish(None, "unused", AS_OF, controls)
    controls["invoice_balances_cents"]["I0"] = 9.5
    with pytest.raises(ValueError, match="integer cents"):
        publish(None, "unused", AS_OF, controls)
