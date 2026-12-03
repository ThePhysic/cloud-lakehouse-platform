import json
from datetime import date

import pytest

duckdb = pytest.importorskip("duckdb")
from sources.generate import generate
from warehouse.parity import compare
from warehouse.run import source_digest, stage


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


def test_fractional_arrival_after_close_is_reserved_for_next_day(tmp_path):
    source = tmp_path / "seed"
    generate(source, seed=42, scale=4)
    with (source / "snapshot.jsonl").open(encoding="utf-8") as stream:
        event = next(json.loads(line) for line in stream if '"entity_type":"location"' in line)
    event["ingested_at"] = "2025-03-31T23:59:59.500000Z"
    rows = tmp_path / "late.jsonl"
    rows.write_text(json.dumps(event) + "\n", encoding="utf-8")
    with duckdb.connect() as con:
        stage(con, rows, tmp_path / "normalized.jsonl", date(2025, 3, 31))
        assert source_digest(con, date(2025, 3, 30)) == source_digest(con, date(2025, 3, 31))
        assert source_digest(con, date(2025, 3, 31)) != source_digest(con, date(2025, 4, 1))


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
    assert compare(warehouse, spark) == {"shipments": 1, "receivables": 1}
    shard = spark / "receivables" / "part-0.csv"
    with shard.open("a", encoding="utf-8") as handle:
        handle.write("I0,USD,2400\n")
    with pytest.raises(ValueError, match="duplicate"):
        compare(warehouse, spark)
