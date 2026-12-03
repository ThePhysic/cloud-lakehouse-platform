import json
import hashlib
from datetime import date

import pytest

duckdb = pytest.importorskip("duckdb")
from contracts.events import event_id_for
from sources.generate import generate
from warehouse import run
from warehouse.parity import compare
from warehouse.run import source_digest, stage


def test_effective_location_capacity_acquisition_and_pinned_controls(tmp_path, monkeypatch):
    pytest.importorskip("dbt.cli.main")
    source = tmp_path / "source"
    generate(source, seed=42, scale=4)
    events = source / "events.jsonl"
    controls = source / "oracle.json"
    original = controls.read_bytes()
    extra = []
    history = [json.loads(line) for line in events.read_text(encoding="utf-8").splitlines()]
    delivered = next(
        r
        for r in history
        if r["entity_type"] == "shipment" and r["payload"]["status"] == "delivered"
    )
    dispatch_id = event_id_for("shipment", delivered["entity_id"], 1)
    history = [r for r in history if r["event_id"] != dispatch_id]
    # This dispatch revision was not business-effective until delivery, despite early ingestion.
    extra.append(
        dict(
            delivered,
            event_id=dispatch_id,
            entity_version=1,
            event_time=delivered["payload"]["delivered_at"],
            ingested_at=delivered["payload"]["dispatched_at"],
            payload=dict(delivered["payload"], status="dispatched", delivered_at=None),
        )
    )

    def add(kind, key, version, when, payload=None):
        op = "delete" if payload is None else "upsert"
        extra.append(
            {
                "event_id": event_id_for(kind, key, version),
                "source_system": "pg.memberships",
                "event_type": f"{kind}.{op}",
                "schema_version": 1,
                "entity_type": kind,
                "entity_id": key,
                "entity_version": version,
                "event_time": when,
                "ingested_at": when,
                "correlation_id": f"{kind}/{key}",
                "op": op,
                "payload": payload or {},
            }
        )

    site = {"name": "New Club", "state_code": "NY", "daily_capacity": 5}
    add("location", "L-extra", 1, "2025-02-07T12:00:00Z", site)
    add("location", "L-extra", 2, "2025-02-09T08:00:00Z", dict(site, daily_capacity=2**31))
    add("location", "L-extra", 3, "2025-02-10T11:00:00Z")
    joined = "2025-02-08T11:00:00Z"
    membership = {
        "member_id": "U0",
        "plan_id": "P0",
        "location_id": "L-extra",
        "effective_at": joined,
        "monthly_price_cents": 6900,
        "status": "active",
    }
    add("membership", "M-extra", 1, joined, membership)
    add("membership", "M-extra", 2, "2025-02-10T09:00:00Z")
    add(
        "visit",
        "V-extra",
        1,
        joined,
        {"membership_id": "M-extra", "location_id": "L-extra", "visited_at": joined},
    )
    with events.open("w", encoding="utf-8") as handle:
        for row in [*history, *extra]:
            handle.write(json.dumps(row) + "\n")
    build = run.run_dbt

    def replace_controls(*args, **kwargs):
        controls.write_text("{}", encoding="utf-8")
        build(*args, **kwargs)

    monkeypatch.setattr(run, "run_dbt", replace_controls)
    state = tmp_path / "warehouse"
    release = run.publish(events, state, "2025-03-31", controls)
    assert release["control_digest"] == hashlib.sha256(original).hexdigest()
    with duckdb.connect(str(state / "warehouse.duckdb"), read_only=True) as con:
        assert con.execute(
            "select daily_capacity, visits from p7_work.location_utilization "
            "where location_id='L-extra' order by visit_day"
        ).fetchall() == [(5, 0), (5, 1), (2**31, 0), (2**31, 0)]
        assert con.execute(
            "select month_end,new_memberships,active_memberships from p7_work.membership_monthly "
            "where location_id='L-extra' order by month_end"
        ).fetchall() == [(date(2025, 2, 28), 1, 0), (date(2025, 3, 31), 0, 0)]
        assert con.execute(
            "select count(*) from p7_work.shipment_features where shipment_id=?",
            [delivered["entity_id"]],
        ).fetchone() == (0,)
        malformed = json.loads(original)
        malformed["invoice_balances_cents"]["nonexistent"] = None
        with pytest.raises(ValueError, match="integer cents"):
            run.check_controls(con, malformed, date(2025, 3, 31))

    # An adjustment posted before issue balances to the penny but must still block publication.
    invoice = next(r for r in history if r["entity_type"] == "invoice")
    extra.clear()
    add(
        "adjustment",
        "A-invalid",
        1,
        "2025-03-30T00:00:00Z",
        {
            "invoice_id": invoice["entity_id"],
            "amount_cents": 0,
            "effective_at": "2024-12-01T00:00:00Z",
        },
    )
    extra[-1]["source_system"] = invoice["source_system"]
    invalid = source / "invalid.jsonl"
    invalid.write_text(json.dumps(extra[0]) + "\n", encoding="utf-8")
    controls.write_bytes(original)
    with pytest.raises(RuntimeError, match="dbt build failed"):
        run.publish(invalid, state, "2025-03-31", controls)
    assert json.loads((state / "current.json").read_text())["release_id"] == release["release_id"]
    with duckdb.connect(str(state / "warehouse.duckdb"), read_only=True) as con:
        assert con.execute("select * from p7_work.reconciliation").fetchall() == [
            ("A-invalid", "adjustment_before_invoice")
        ]


def test_conflicting_versions_do_not_advance_landing(tmp_path):
    source = tmp_path / "seed"
    generate(source, seed=42, scale=4)
    with duckdb.connect(str(tmp_path / "warehouse.db")) as con:
        con.begin()
        stage(con, source / "snapshot.jsonl", tmp_path / "validated.jsonl", date(2025, 1, 31))
        con.commit()
    data = [json.loads(line) for line in (source / "snapshot.jsonl").read_text().splitlines()]
    location = next(r for r in data if r["entity_type"] == "location")
    location["payload"]["daily_capacity"] += 1
    bad = tmp_path / "bad.jsonl"
    bad.write_text(json.dumps(location) + "\n", encoding="utf-8")
    with duckdb.connect(str(tmp_path / "warehouse.db")) as con:
        before = con.execute("select count(*) from p7_landing.events").fetchone()
        con.begin()
        with pytest.raises(ValueError, match="conflicting"):
            stage(con, bad, tmp_path / "validated2.jsonl", date(2025, 1, 31))
        con.rollback()
        assert con.execute("select count(*) from p7_landing.events").fetchone() == before


def test_changed_transform_cannot_publish_under_a_different_revision(tmp_path, monkeypatch):
    source, state = tmp_path / "source", tmp_path / "state"
    generate(source, scale=2)
    monkeypatch.setattr(run, "transform_digest", iter(["before", "after"]).__next__)
    monkeypatch.setattr(run, "run_dbt", lambda *args, **kwargs: None)
    monkeypatch.setattr(run, "check_controls", lambda *args: None)
    with pytest.raises(RuntimeError, match="transform files changed"):
        run.publish(source / "events.jsonl", state, "2025-03-31")
    assert not (state / "current.json").exists()


def test_last_fractional_second_belongs_to_its_utc_day(tmp_path):
    source = tmp_path / "seed"
    generate(source, seed=42, scale=4)
    with (source / "snapshot.jsonl").open(encoding="utf-8") as stream:
        event = next(json.loads(line) for line in stream if '"entity_type":"location"' in line)
    event["ingested_at"] = "2025-03-31T23:59:59.500000Z"
    rows = tmp_path / "late.jsonl"
    rows.write_text(json.dumps(event) + "\n", encoding="utf-8")
    with duckdb.connect() as con:
        stage(con, rows, tmp_path / "normalized.jsonl", date(2025, 3, 31))
        assert source_digest(con, date(2025, 3, 30)) != source_digest(con, date(2025, 3, 31))
        assert source_digest(con, date(2025, 3, 31)) == source_digest(con, date(2025, 4, 1))


def test_existing_landing_normalizes_utc_before_comparing_replayed_versions(tmp_path):
    source = tmp_path / "source"
    generate(source, seed=42, scale=4)
    row = next(
        json.loads(line)
        for line in (source / "events.jsonl").read_text().splitlines()
        if '"entity_type":"invoice"' in line
    )
    batch = tmp_path / "batch.jsonl"
    batch.write_text(json.dumps(row) + "\n", encoding="utf-8")
    database = str(tmp_path / "warehouse.db")
    cutoff = date(2025, 3, 31)
    with duckdb.connect(database) as con:
        stage(con, batch, tmp_path / "normalized", cutoff)
        expected = source_digest(con, cutoff)
        legacy = dict(row["payload"])
        legacy["issued_at"] = legacy["issued_at"].replace("Z", ".000+0000")
        con.execute("update p7_landing.events set payload_json=?", [json.dumps(legacy)])
        con.execute("drop table p7_landing.migrations")
    with duckdb.connect(database) as con:
        stage(con, batch, tmp_path / "normalized", cutoff)
        assert con.execute("select count(*) from p7_landing.events").fetchone() == (1,)
        assert source_digest(con, cutoff) == expected
        assert con.execute("select count(*) from p7_landing.migrations").fetchone() == (1,)


def test_parity_detects_duplicate_or_missing_grain(tmp_path):
    warehouse = tmp_path / "warehouse"
    spark = tmp_path / "spark"
    warehouse.mkdir()
    for name, contents in [
        ("shipments", "shipment_count,completed,on_time\n1,1,1\n"),
        ("receivables", "invoice_id,currency,outstanding_cents\nI0,USD,2400\n"),
    ]:
        (warehouse / f"{name}.csv").write_text(contents, encoding="utf-8")
        directory = spark / name
        directory.mkdir(parents=True)
        (directory / "part-0.csv").write_text(contents, encoding="utf-8")
    manifest = {
        "as_of": "2025-03-31",
        "release_id": warehouse.name,
        "quality_status": "passed",
        "control_content_digest": "abc",
        "products": {
            file.stem: {"sha256": hashlib.sha256(file.read_bytes()).hexdigest()}
            for file in warehouse.glob("*.csv")
        },
    }
    (warehouse / "manifest.json").write_text(json.dumps(manifest))
    meta = {
        "release": spark.name,
        "cutoff": "2025-03-31T23:59:59.999999Z",
        "oracle_checked": True,
        "history_version": 0,
        "control_digest": "abc",
    }
    metadata = spark / "release_metadata" / "part-0.json"
    metadata.parent.mkdir()
    metadata.write_text(json.dumps(dict(meta, cutoff="2025-03-30T23:59:59.999999Z")))
    with pytest.raises(ValueError, match="cutoffs"):
        compare(warehouse, spark)
    metadata.write_text(json.dumps(dict(meta, control_digest="other")))
    with pytest.raises(ValueError, match="controls"):
        compare(warehouse, spark)
    metadata.write_text(json.dumps(meta))
    assert compare(warehouse, spark) == {"shipments": 1, "receivables": 1}
    shard = spark / "receivables" / "part-0.csv"
    with shard.open("a", encoding="utf-8") as handle:
        handle.write("I0,USD,2400\n")
    with pytest.raises(ValueError, match="duplicate"):
        compare(warehouse, spark)
