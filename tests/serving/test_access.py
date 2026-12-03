import hashlib
import json

from fastapi.testclient import TestClient

from api.app import create_app
from api.releases import Release, Unavailable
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
    path = tmp_path / "releases" / "fixture"
    path.mkdir(parents=True)
    raw = b"invoice_id,currency\nI1,USD\nI2,USD\nI3,USD\n"
    file = path / "receivables.csv"
    file.write_bytes(raw)
    manifest = {
        "release_id": "fixture",
        "quality_status": "passed",
        "products": {"receivables": {"file": file.name, "sha256": hashlib.sha256(raw).hexdigest()}},
    }
    (path / "manifest.json").write_text(json.dumps(manifest))
    (tmp_path / "current.json").write_text('{"release_id":"fixture"}')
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
    file.write_bytes(b"changed")
    with pytest.raises(Unavailable, match="checksum"):
        pinned.verify("receivables")
