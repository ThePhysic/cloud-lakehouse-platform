"""Train a bounded shipment-delay classifier from a checksum-pinned governed release."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import platform
from datetime import datetime
from pathlib import Path

import mlflow
import sklearn
from sklearn.feature_extraction import DictVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, brier_score_loss

from api.releases import Release


class InsufficientTrainingData(ValueError):
    """The governed product cannot support this chronological evaluation."""


def instant(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def features(row):
    return {
        "carrier": row["carrier_id"],
        "route": row["route_id"],
        "promised_hours": (
            instant(row["promised_at"]) - instant(row["dispatched_at"])
        ).total_seconds()
        / 3600,
        "dispatch_weekday": str(instant(row["dispatched_at"]).weekday()),
    }


def train(state: Path, tracking_uri: str):
    release = Release.current(state)
    with release.verified_csv("shipment_features") as source:
        rows = sorted(csv.DictReader(source), key=lambda r: instant(r["prediction_at"]))
    if len(rows) < 8:
        raise InsufficientTrainingData(
            "At least eight completed shipments with a known dispatch are required"
        )
    split = instant(rows[int(len(rows) * 0.75)]["prediction_at"])
    training = [
        r
        for r in rows
        if instant(r["prediction_at"]) < split and instant(r["outcome_known_at"]) < split
    ]
    testing = [r for r in rows if instant(r["prediction_at"]) >= split]
    labels = [int(r["delayed"]) for r in training]
    if set(labels) != {0, 1} or not testing:
        raise InsufficientTrainingData(
            "Time split needs both training labels and at least one evaluation record"
        )
    vectorizer = DictVectorizer()
    x_train = vectorizer.fit_transform(features(r) for r in training)
    x_test = vectorizer.transform(features(r) for r in testing)
    model = LogisticRegression(random_state=42, max_iter=1000).fit(x_train, labels)
    truth = [int(r["delayed"]) for r in testing]
    prior = sum(labels) / len(labels)
    metrics = {
        "model_brier": float(brier_score_loss(truth, model.predict_proba(x_test)[:, 1])),
        "baseline_brier": float(brier_score_loss(truth, [prior] * len(testing))),
        "accuracy": float(accuracy_score(truth, model.predict(x_test))),
    }
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment("P7 shipment delay at dispatch")
    product = release.manifest["products"]["shipment_features"]
    with mlflow.start_run() as run:
        params = {
            "release": release.manifest["release_id"],
            "features_sha256": product["sha256"],
            "split_at": split.isoformat(),
            "training_rows": len(training),
            "test_rows": len(testing),
            "classifier": "logistic_regression",
            "regularization_C": model.C,
            "baseline_prior": prior,
            "sklearn": sklearn.__version__,
            "python": platform.python_version(),
            "training_code_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        }
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)
        mlflow.log_dict(
            {
                "feature_order": vectorizer.get_feature_names_out().tolist(),
                "coefficients": model.coef_[0].tolist(),
                "intercept": float(model.intercept_[0]),
                "classes": model.classes_.tolist(),
                "link": "logit",
            },
            "model.json",
        )
        mlflow.log_dict(
            {
                "release": params["release"],
                "source_digest": release.manifest["input_digest"],
                "product": product,
                "training_shipment_ids": [r["shipment_id"] for r in training],
                "test_shipment_ids": [r["shipment_id"] for r in testing],
            },
            "dataset.json",
        )
        return {"run_id": run.info.run_id, "params": params, "metrics": metrics}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--tracking-uri", required=True)
    args = parser.parse_args()
    print(json.dumps(train(args.state, args.tracking_uri), indent=2))
