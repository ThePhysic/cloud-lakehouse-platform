from ml.train import features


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
