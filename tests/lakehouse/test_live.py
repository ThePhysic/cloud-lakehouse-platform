"""Run continuously triggered sources and verify data appears before shutdown."""

import json
from threading import Event, Thread
from time import monotonic, sleep

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("delta")
from delta.tables import DeltaTable

from lakehouse.operations import by_carrier
from lakehouse.runtime import session
from lakehouse.stream import process
from sources.generate import generate


def test_live_shipment_dashboard(tmp_path):
    spark = session("P7 continuous operation test")
    root = str(tmp_path / "lake")
    landing = tmp_path / "landing"
    landing.mkdir()
    generate(tmp_path / "source", scale=2)
    rows = [
        json.loads(line)
        for line in (tmp_path / "source/authoritative.jsonl").read_text().splitlines()
    ]
    shipments = [r for r in rows if r["entity_type"] == "shipment"]
    errors = []
    ended = Event()

    def run():
        try:
            process(spark, root, input_path=str(landing), continuous=True)
        except Exception as exc:  # noqa: BLE001 -- propagate driver-thread failures to pytest
            errors.append(exc)
        finally:
            ended.set()

    driver = Thread(target=run, daemon=True)
    driver.start()
    try:
        staged = tmp_path / "new.tmp"
        staged.write_text("".join(json.dumps(r) + "\n" for r in shipments))
        staged.replace(landing / "001.jsonl")
        deadline = monotonic() + 240
        while monotonic() < deadline:
            if errors:
                raise errors[0]
            path = root + "/operational/shipment_events"
            if DeltaTable.isDeltaTable(spark, path):
                stats = by_carrier(spark.read.format("delta").load(path)).collect()
                if sum(r.shipments for r in stats) == len(shipments):
                    assert sum(r.completed for r in stats) == len(shipments)
                    assert all(r.latest_update.endswith("Z") for r in stats)
                    break
            sleep(2)
        else:
            pytest.fail("Live carrier dashboard never reflected the landed events")
    finally:
        # Stop one query as the service supervisor would. The driver stops peers.
        if spark.streams.active:
            spark.streams.active[-1].stop()
        driver.join(timeout=45)
        spark.stop()
    assert ended.is_set()
    assert not errors
