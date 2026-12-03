import hashlib
import json

from fastapi.testclient import TestClient

from api.app import Receivable, create_app
from api.releases import Release, Unavailable
from warehouse.common import canonical
import pytest


def test_analyst_cannot_read_finance_or_operational_diagnostics(tmp_path):
    secret = "a" * 32
    client = TestClient(create_app(tmp_path, {secret: "analyst"}))
    headers = {"Authorization": "Bearer " + secret}
    assert client.get("/v1/data-products").status_code == 401
    assert client.get("/v1/finance/receivables", headers=headers).status_code == 403
    assert client.get("/v1/finance/receivables/I0/lineage", headers=headers).status_code == 403
    assert client.get("/v1/operations/health", headers=headers).status_code == 403
    assert client.get("/v1/data-products", headers=headers).status_code == 503


def test_pin_checksum_and_pagination(tmp_path):
    raw = b"invoice_id,currency\nI1,USD\nI2,USD\nI3,USD\n"
    manifest = {
        "as_of": "2025-03-31",
        "quality_status": "passed",
        "products": {
            "receivables": {
                "file": "receivables.csv",
                "rows": 3,
                "sha256": hashlib.sha256(raw).hexdigest(),
            }
        },
    }
    release_id = hashlib.sha256(canonical(manifest).encode()).hexdigest()
    manifest.update(release_id=release_id, published_at="2025-04-01T00:00:00Z")
    path = tmp_path / "releases" / release_id
    path.mkdir(parents=True)
    file = path / "receivables.csv"
    file.write_bytes(raw)
    (path / "manifest.json").write_text(json.dumps(manifest))
    (tmp_path / "current.json").write_text(json.dumps({"release_id": release_id}))
    pinned = Release.current(tmp_path)
    token = "f" * 32
    client = TestClient(create_app(tmp_path, {token: "finance"}))
    assert (
        client.get(
            "/v1/finance/receivables?offset=2&release_id=previous",
            headers={"Authorization": "Bearer " + token},
        ).status_code
        == 409
    )
    rows, next_offset = pinned.page("receivables", 0, 2, {"currency": "USD"})
    assert [r["invoice_id"] for r in rows] == ["I1", "I2"] and next_offset == 2
    assert pinned.page("receivables", next_offset, 2, {})[1] is None
    file.write_bytes(raw[:-3] + b"AD\n")
    with pytest.raises(Unavailable, match="checksum"):
        pinned.verify("receivables")
    response = client.get(
        "/v1/finance/receivables?limit=1", headers={"Authorization": "Bearer " + token}
    )
    assert response.status_code == 503 and "checksum" in response.json()["detail"]
    manifest["products"]["receivables"]["rows"] += 1
    (path / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(Unavailable, match="readable publication"):
        Release.current(tmp_path)


def test_failed_first_release_is_visible_to_operator(tmp_path):
    (tmp_path / "attempts").mkdir()
    (tmp_path / "attempts" / "run.json").write_text(
        '{"status":"failed","classification":"reconciliation"}'
    )
    token = "o" * 32
    client = TestClient(create_app(tmp_path, {token: "operator"}))
    response = client.get("/v1/operations/health", headers={"Authorization": "Bearer " + token})
    assert response.status_code == 503
    assert response.json()["failure_classification"] == "reconciliation"
    assert response.json()["publication_status"] == "unavailable"


def test_warehouse_invoice_times_are_explicit_utc():
    row = Receivable(
        invoice_id="I1",
        customer_id="C1",
        currency="USD",
        issued_at="2025-01-02T23:59:59.5",
        due_at="2025-01-09T08:00:00-05:00",
        issued_cents=50,
        adjustment_cents=0,
        allocated_cents=0,
        outstanding_cents=50,
        age_bucket="current",
    )
    assert row.model_dump(mode="json")["issued_at"] == "2025-01-02T23:59:59.500000Z"
    assert row.model_dump(mode="json")["due_at"] == "2025-01-09T13:00:00Z"
