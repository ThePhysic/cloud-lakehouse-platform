from ml.train import features
import json
import pytest


def test_dispatch_features_exclude_final_outcome_and_identity():
    inputs = {
        "carrier_id": "C",
        "route_id": "R",
        "promised_at": "2025-02-02T00:00:00",
        "dispatched_at": "2025-01-31T00:00:00",
    }
    assert features(
        dict(inputs, delayed=1, invoice_balance=42, delivered_at="2025-06-01")
    ) == features(inputs)
    assert features(inputs)["promised_hours"] == 48


def test_demo_rejects_work_directory_reuse_before_regenerating(tmp_path):
    from scripts.demo import run

    source = tmp_path / "source"
    source.mkdir()
    oracle = source / "oracle.json"
    original = json.dumps({"seed": 7, "scale": 10})
    oracle.write_text(original)
    with pytest.raises(ValueError, match="separate work directory"):
        run(tmp_path, seed=8, scale=10)
    assert oracle.read_text() == original
    assert list(source.iterdir()) == [oracle]
