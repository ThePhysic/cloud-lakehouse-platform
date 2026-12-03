import csv
import hashlib
import io
import json
import os
from contextlib import closing, contextmanager
from http.server import ThreadingHTTPServer
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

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


def test_incomplete_http_body_retries_with_original_credentials(monkeypatch):
    from ingestion import batch

    replies = [b"truncated", b"complete response"]

    def read_response(request, timeout):
        assert request.unredirected_hdrs["Authorization"] == "Bearer local"
        assert "Authorization" not in request.headers
        response = io.BytesIO(replies.pop(0))
        response.headers = {"Content-Length": "17"}
        return response

    monkeypatch.setattr(batch, "urlopen", read_response)
    monkeypatch.setattr(batch.time, "sleep", lambda _: None)
    assert batch.fetch_page("http://127.0.0.1/", "local", retries=1) == b"complete response"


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


def test_unrepresentable_records_do_not_abort_other_rows(fixture):
    rows = read(fixture / "events.jsonl")
    valid = next(r for r in rows if r["entity_type"] == "payment")
    site = next(r for r in rows if r["entity_type"] == "location")
    adj = next(r for r in rows if r["entity_type"] == "adjustment")
    validate(dict(adj, payload=dict(adj["payload"], amount_cents=-(2**63))))
    validate(
        dict(
            valid, entity_version=2**63 - 1, payload=dict(valid["payload"], amount_cents=2**63 - 1)
        )
    )
    path = fixture / "bounds.jsonl"
    write_lines(
        path,
        [
            dict(valid, entity_version=2**63),
            dict(valid, payload=dict(valid["payload"], amount_cents=2**63)),
            dict(adj, payload=dict(adj["payload"], amount_cents=-(2**63) - 1)),
            dict(site, payload=dict(site["payload"], daily_capacity=-1)),
            dict(valid, entity_id="bad\0id"),
            dict(valid, correlation_id="bad\ud800"),
            dict(valid, event_time="2025-01-01T00:00:00.0000001Z"),
            dict(valid, unexpected_field=True),
            valid,
        ],
    )
    with closing(open_landing(fixture / "landing.sqlite")) as db:
        result = ingest_file(db, "boundary", path, digest(path))
        assert (result["accepted"], result["quarantined"]) == (1, 8)


def test_utf8_warehouse_bounds_include_multibyte_and_json_escapes(fixture):
    row = next(r for r in read(fixture / "events.jsonl") if r["entity_type"] == "carrier")
    validate(dict(row, entity_id="é" * 128))
    with pytest.raises(ContractError, match="invalid_entity_id"):
        validate(dict(row, entity_id="é" * 129))
    with pytest.raises(ContractError, match="invalid_entity_id"):
        validate(dict(row, entity_id="id "))
    member = next(r for r in read(fixture / "events.jsonl") if r["entity_type"] == "member")
    for ref in ("site ", "é" * 129):
        with pytest.raises(ContractError, match="invalid_home_location_id"):
            validate(dict(member, payload={"home_location_id": ref}))
    validate(dict(row, payload={"name": "a" * (65535 - len('{"name":""}'))}))
    with pytest.raises(ContractError, match="payload_too_large"):
        validate(dict(row, payload={"name": '"é' * 20000}))


@pytest.mark.parametrize(
    "fmt,broken",
    [
        ("json", b'{"wrong":1}'),
        ("parquet", b"partial parquet"),
        ("csv", b"bad,bad\nx,y\n"),
        ("csv", b'"unterminated'),
    ],
)
def test_unreadable_documents_keep_only_raw_and_diagnostic(fixture, fmt, broken):
    if fmt == "parquet":
        pytest.importorskip("pyarrow")
    path = fixture / f"bad.{fmt}"
    if broken == b'"unterminated':
        row = read(fixture / "events.jsonl")[0]
        with path.open("w", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=row)
            writer.writeheader()
            writer.writerow(dict(row, payload=json.dumps(row["payload"])))
        broken = path.read_bytes() + broken
    path.write_bytes(broken)
    with closing(open_landing(fixture / "landing.sqlite")) as db:
        result = ingest_file(db, "broken", path, digest(path))
        assert result == {"accepted": 0, "quarantined": 1, "duplicate": 0, "duplicate_document": 0}
        assert db.execute("select content from raw").fetchone()[0] == broken
        assert db.execute("select count(*) from events").fetchone()[0] == 0
        assert db.execute("select line,reason from quarantine").fetchall() == [
            (0, "malformed_document")
        ]


def test_api_diagnostic_for_malformed_page_and_truncated_prefix(fixture):
    row = read(fixture / "events.jsonl")[0]
    feed = fixture / "damaged.jsonl"
    write_lines(feed, [row])
    with api_server(feed) as endpoint, closing(open_landing(fixture / "landing.sqlite")) as db:
        ingest_api(db, "api", endpoint, token="test-secret")
        cursor = db.execute("select * from cursor").fetchone()
        with feed.open("ab") as out:
            out.write(b"not json\n")
        with pytest.raises(HTTPError) as bad:
            ingest_api(db, "api", endpoint, token="test-secret")
        assert bad.value.code == 422
        feed.write_bytes(b"")
        with pytest.raises(HTTPError) as short:
            ingest_api(db, "api", endpoint, token="test-secret")
        assert short.value.code == 409
        feed.unlink()
        with pytest.raises(HTTPError) as unavailable:
            urlopen(Request(endpoint, headers={"Authorization": "Bearer test-secret"}))
        assert unavailable.value.code == 503
        assert db.execute("select * from cursor").fetchone() == cursor


def test_reconstruction_rejects_conflicting_revisions_in_any_order(fixture):
    from ingestion.reconcile import reconstruct

    row = read(fixture / "events.jsonl")[0]
    latest = dict(row, entity_version=2, event_id="v2")
    conflict = dict(row, correlation_id="different")
    for sequence in ([latest, row, conflict], [row, conflict, latest]):
        with pytest.raises(ValueError, match="conflicting_entity_version"):
            reconstruct(sequence)
    with pytest.raises(ValueError, match="conflicting_event_id"):
        reconstruct([row, dict(latest, event_id=row["event_id"])])


def test_equivalent_instant_spellings_survive_transport_and_legacy_landing(fixture):
    from ingestion.reconcile import reconstruct

    payment = next(r for r in read(fixture / "events.jsonl") if r["entity_type"] == "payment")
    ts = "2025-02-17T16:00:12.500000Z"
    source = dict(
        payment, event_time=ts, ingested_at=ts, payload=dict(payment["payload"], received_at=ts)
    )
    alternate = "2025-02-17 16:00:12.5+00:00"
    raw = dict(
        source,
        event_time=alternate,
        ingested_at=alternate,
        payload=dict(source["payload"], received_at=alternate),
    )
    assert validate(raw) == source and raw["payload"]["received_at"] == alternate
    assert len(reconstruct([raw, source])) == 1
    path = fixture / "mixed.jsonl"
    write_lines(path, [raw, source])
    with closing(open_landing(fixture / "landing.sqlite")) as db:
        result = ingest_file(db, "first", path, digest(path))
        assert (result["accepted"], result["duplicate"]) == (1, 1)
        db.execute(
            "update events set document=?",
            (json.dumps(raw, sort_keys=True, separators=(",", ":")),),
        )
        db.commit()
        result = ingest_file(db, "second", path, digest(path))
        assert (result["accepted"], result["duplicate"]) == (0, 2)


def test_decode_distinguishes_wire_damage_and_registry_failures(monkeypatch):
    from ingestion import cdc

    pytest.importorskip("fastavro")
    wire = b"\0\0\0\0\1\x02"
    monkeypatch.setattr(cdc, "request", lambda _: {"schema": '"long"'})
    assert cdc.decode(wire, "test-known") == 1
    with pytest.raises(ContractError, match="trailing_avro_data"):
        cdc.decode(wire + b"junk", "test-known")

    def missing(_):
        raise HTTPError("test", 404, "", {}, io.BytesIO(b'{"error_code":40403}'))

    monkeypatch.setattr(cdc, "request", missing)
    with pytest.raises(ContractError, match="unknown_avro_schema"):
        cdc.decode(wire, "test-removed")

    def transient(_):
        raise HTTPError("test", 503, "", {}, io.BytesIO(b"{}"))

    monkeypatch.setattr(cdc, "request", transient)
    with pytest.raises(HTTPError):
        cdc.decode(wire, "test-offline")
    monkeypatch.setattr(cdc, "request", lambda _: {})
    with pytest.raises(RuntimeError, match="invalid_registry_response"):
        cdc.decode(wire, "test-unreadable")


def test_audit_snapshot_counts_offsets_across_gaps_and_concurrent_appends(monkeypatch):
    pytest.importorskip("confluent_kafka")
    from types import SimpleNamespace

    import ingestion.verify_cdc as audit

    def record(offset, value, error=None):
        return SimpleNamespace(
            partition=lambda: 1,
            offset=lambda: offset,
            value=lambda: json.dumps(value).encode(),
            error=lambda: error,
        )

    class Cursor:
        def __init__(self, config):
            assert config["enable.partition.eof"]

        def list_topics(self, topic, timeout):
            return SimpleNamespace(
                topics={topic: SimpleNamespace(error=None, partitions={1: None})}
            )

        def get_watermark_offsets(self, partition, timeout):
            return (5, 11)

        def assign(self, partitions):
            assert partitions[0].offset == 5

        def consume(self, batch, timeout):
            return [
                record(7, "kept"),
                record(11, None, audit.KafkaError(audit.KafkaError._PARTITION_EOF)),
                record(12, "published after cutoff"),
            ]

        def close(self):
            pass

    monkeypatch.setattr(audit, "Consumer", Cursor)
    assert audit.topic_snapshot("test", "canonical") == ["kept"]


@pytest.mark.skipif(
    os.getenv("P7_TEST_POSTGRES") != "1", reason="requires initialized local CDC source"
)
def test_source_writer_recovers_after_missing_delete_and_replay(fixture):
    from uuid import uuid4

    from contracts.events import event_id_for
    from sources.database import apply_event, connect

    row = next(r for r in read(fixture / "events.jsonl") if r["entity_type"] == "customer")
    key = str(uuid4())
    base = dict(row, entity_id=key, event_id=event_id_for("customer", key, 1))
    delete = dict(
        base,
        entity_version=2,
        event_id=event_id_for("customer", key, 2),
        op="delete",
        event_type="customer.delete",
        payload={},
    )
    with connect() as db:
        with pytest.raises(ValueError, match="delete_requires_existing_record"):
            apply_event(db, delete)
        assert apply_event(db, base)
        assert not apply_event(db, dict(base, provenance={"source": "second-route"}))
        old_event = dict(base, event_time=base["event_time"].replace("Z", "+00:00"))
        old_digest = hashlib.sha256(
            json.dumps(old_event, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        db.execute(
            "update p7_control.revisions set digest=%s where kind='customer' and entity_id=%s",
            (old_digest, key),
        )
        assert not apply_event(db, dict(base, provenance={"source": "pg-snapshot"}))
        with pytest.raises(ValueError, match="conflicting_revision"):
            apply_event(db, dict(base, payload=dict(base["payload"], name="different")))
        assert apply_event(db, delete)
        assert not apply_event(db, delete)
        db.rollback()
