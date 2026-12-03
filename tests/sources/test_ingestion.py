import csv
import hashlib
import json
from contextlib import closing, contextmanager
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError

import pytest

from contracts.events import REFERENCES, ContractError, validate
from ingestion.batch import ingest_api, ingest_file, open_landing
from ingestion.cdc import canonical
from sources.api import handler
from sources.generate import generate, write_lines


def read(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture
def fixture(tmp_path):
    generate(tmp_path, seed=9, scale=14)
    return tmp_path


@pytest.mark.parametrize("seed,scale", [(0, 1), (42, 20), (103, 40)])
def test_fixture_oracles_and_history(tmp_path, seed, scale):
    generate(tmp_path, seed, scale)
    all_rows = read(tmp_path / "events.jsonl")
    assert len({r["event_id"] for r in all_rows}) == len(all_rows) - 1
    for data, truth in (("snapshot", "snapshot_oracle"), ("authoritative", "oracle")):
        rows = read(tmp_path / f"{data}.jsonl")
        oracle = json.loads((tmp_path / f"{truth}.json").read_bytes())
        current = {(r["entity_type"], r["entity_id"]): validate(r)["payload"] for r in rows}
        balances, paid, active, mrr, delivered, on_time = {}, 0, 0, 0, 0, 0
        for (kind, ident), row in current.items():
            for field, dest in REFERENCES.get(kind, {}).items():
                assert (dest, row[field]) in current
            if kind == "invoice":
                balances[ident] = row["amount_cents"]
            if kind == "membership" and row["status"] == "active":
                active += 1
                mrr += row["monthly_price_cents"]
            if kind == "shipment" and row["delivered_at"]:
                delivered += 1
                on_time += int(row["delivered_at"] <= row["promised_at"])
        for (kind, _), row in current.items():
            if kind == "payment":
                paid += row["amount_cents"]
            if kind == "allocation":
                balances[row["invoice_id"]] -= row["amount_cents"]
            if kind == "adjustment":
                balances[row["invoice_id"]] += row["amount_cents"]
        assert balances == oracle["invoice_balances_cents"]
        assert sum(balances.values()) == oracle["outstanding_cents"]
        assert (paid, active, mrr, delivered, on_time) == tuple(
            oracle[k]
            for k in (
                "payment_total_cents",
                "active_memberships",
                "mrr_cents",
                "delivered_count",
                "on_time_count",
            )
        )
    reversed_state = {}
    for row in reversed(all_rows):
        key = row["entity_type"], row["entity_id"]
        if (
            key not in reversed_state
            or row["entity_version"] > reversed_state[key]["entity_version"]
        ):
            reversed_state[key] = row
    assert {r["event_id"] for r in reversed_state.values() if r["op"] != "delete"} == {
        r["event_id"] for r in read(tmp_path / "authoritative.jsonl")
    }
    first = digest(tmp_path / "events.jsonl")
    generate(tmp_path, seed, scale)
    assert digest(tmp_path / "events.jsonl") == first


@pytest.mark.parametrize("fmt", ["csv", "json", "jsonl", "parquet"])
def test_file_formats_replay_and_partial_upload(fixture, fmt):
    row = read(fixture / "events.jsonl")[0]
    path = fixture / f"intake.{fmt}"
    flat = dict(row, payload=json.dumps(row["payload"]))
    if fmt == "csv":
        with path.open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=row)
            writer.writeheader()
            writer.writerow(flat)
    elif fmt == "json":
        path.write_text(json.dumps([row]))
    elif fmt == "parquet":
        pa = pytest.importorskip("pyarrow")
        import pyarrow.parquet as pq

        pq.write_table(pa.Table.from_pylist([flat]), path)
    else:
        write_lines(path, [row])
    with closing(open_landing(fixture / "landing.sqlite")) as db:
        with pytest.raises(ValueError, match="incomplete"):
            ingest_file(db, "test", path, "incorrect")
        assert db.execute("SELECT COUNT(*) FROM raw").fetchone()[0] == 0
        assert ingest_file(db, "test", path, digest(path))["accepted"] == 1
        assert ingest_file(db, "test", path, digest(path))["duplicate_document"] == 1
        assert db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 1


def test_conflict_quarantine_and_private_diagnostics(fixture):
    row = read(fixture / "events.jsonl")[0]
    path = fixture / "invalid.jsonl"
    write_lines(
        path, [row, row, dict(row, event_id="conflict"), None, dict(row, schema_version=99)]
    )
    with closing(open_landing(fixture / "landing.sqlite")) as db:
        result = ingest_file(db, "dirty", path, digest(path))
        assert result == {"accepted": 1, "duplicate": 1, "quarantined": 3, "duplicate_document": 0}
        reasons = {r[0] for r in db.execute("SELECT reason FROM quarantine")}
        assert reasons == {
            "identity_or_revision_conflict",
            "invalid_envelope",
            "unsupported_schema_version",
        }
        assert db.execute("SELECT content FROM raw").fetchone()[0] == path.read_bytes()


@contextmanager
def api_server(path):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler(path, "test-secret"))
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/v1/events"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def test_authenticated_api_resume_append_and_rewrite(fixture):
    feed = fixture / "feed.jsonl"
    events = read(fixture / "events.jsonl")[:8]
    write_lines(feed, events[:6])
    with api_server(feed) as endpoint, closing(open_landing(fixture / "landing.sqlite")) as db:
        with pytest.raises(HTTPError) as err:
            ingest_api(db, "api", endpoint, token="wrong")
        assert (
            err.value.code == 401 and db.execute("SELECT COUNT(*) FROM cursor").fetchone()[0] == 0
        )
        assert ingest_api(db, "api", endpoint, token="test-secret", limit=2, max_pages=1) == 1
        assert db.execute("SELECT position FROM cursor").fetchone()[0] == 2
        ingest_api(db, "api", endpoint, token="test-secret", limit=2)
        write_lines(feed, events)
        ingest_api(db, "api", endpoint, token="test-secret", limit=2)
        assert db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 8
        write_lines(feed, list(reversed(events)))
        with pytest.raises(HTTPError) as err:
            ingest_api(db, "api", endpoint, token="test-secret")
        assert (
            err.value.code == 409 and db.execute("SELECT position FROM cursor").fetchone()[0] == 8
        )


def test_contract_evolution_and_business_semantics(fixture):
    shipment = next(r for r in read(fixture / "events.jsonl") if r["entity_type"] == "shipment")
    upgraded = dict(
        shipment, schema_version=2, payload=dict(shipment["payload"], service_level="priority")
    )
    validate(upgraded)
    with pytest.raises(ContractError, match="unknown_payload"):
        validate(dict(upgraded, schema_version=1))
    with pytest.raises(ContractError, match="negative_monetary"):
        validate(dict(upgraded, payload=dict(upgraded["payload"], cost_cents=-1)))
    with pytest.raises(ContractError, match="timestamp_requires_utc"):
        validate(dict(upgraded, event_time="2025-03-01T12:00:00"))


def test_cdc_images_and_physical_delete(fixture):
    rows = read(fixture / "events.jsonl")
    typed = next(r for r in rows if r["entity_type"] == "visit" and r["entity_id"] == "V-void")
    delete = next(r for r in rows if r["op"] == "delete")
    image = {
        k: typed[k]
        for k in (
            "entity_version",
            "schema_version",
            "event_id",
            "event_time",
            "ingested_at",
            "correlation_id",
        )
    }
    image.update(id=typed["entity_id"], **typed["payload"])
    assert canonical({"op": "r", "source": {"table": "visit"}, "after": image}) == typed
    marked = dict(image, delete_event=json.dumps(delete))
    assert canonical({"op": "u", "source": {"table": "visit"}, "after": marked}) is None
    assert canonical({"op": "d", "source": {"table": "visit"}, "before": marked}) == delete


def test_missing_changes_require_authoritative_repair(fixture):
    from ingestion.reconcile import reconstruct, repair

    retained = read(fixture / "events.jsonl")
    snapshot = read(fixture / "authoritative.jsonl")
    delete = next(r for r in retained if r["op"] == "delete")
    incomplete = [r for r in retained if r != delete]
    with pytest.raises(ValueError, match="missing_delete"):
        repair(incomplete, snapshot, incomplete)
    fixed = repair(incomplete, snapshot, retained)
    assert fixed == [delete]
    assert reconstruct([*incomplete, *fixed, *fixed]) == reconstruct(snapshot)
