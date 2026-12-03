"""Run the portable membership, finance, governed API and ML demonstration."""

import argparse
import json
import secrets
import sys
from datetime import date
from pathlib import Path

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from api.app import create_app
from ml.train import train
from orchestration.interval import seal, validate
from sources.generate import generate
from warehouse.run import publish


def run(root, seed, scale):
    day = date(2025, 3, 31)
    source = root / "source"
    generate(source, seed, scale)
    delivery = seal(source / "events.jsonl", source / "oracle.json", root, day)
    files = validate(root, day, delivery)
    state = root / "warehouse" / day.isoformat()
    release = publish(files / "events.jsonl", state, day, files / "oracle.json")
    keys = {role: secrets.token_hex(32) for role in ("analyst", "finance", "operator")}
    app = create_app(state, {v: k for k, v in keys.items()})

    def query(client, route, role, status=200):
        res = client.get(route, headers={"Authorization": "Bearer " + keys[role]})
        if res.status_code != status:
            raise RuntimeError(f"{route} returned {res.status_code}, expected {status}")
        return res.json()

    with TestClient(app) as client:
        shipments = query(client, "/v1/operations/delivery-performance", "analyst")["rows"][0]
        query(client, "/v1/finance/receivables", "analyst", 403)
        receivable = query(client, "/v1/finance/receivables?limit=1", "finance")["rows"][0]
        evidence = query(
            client, "/v1/finance/receivables/" + receivable["invoice_id"] + "/lineage", "finance"
        )["rows"]
        if not evidence or any(r["invoice_id"] != receivable["invoice_id"] for r in evidence):
            raise RuntimeError("Missing source-level financial lineage")
        query(client, "/v1/memberships/monthly?limit=3", "analyst")
        query(client, "/v1/locations/utilization?limit=3", "analyst")
        quality = query(client, "/v1/operations/health", "operator")
    ml = train(state, (root / "mlruns").resolve().as_uri())
    result = dict(
        seed=seed,
        scale=scale,
        delivery=delivery,
        release_id=release["release_id"],
        shipments=shipments,
        receivable=receivable,
        source_contributions=evidence,
        quality=quality,
        mlflow=ml,
        access={"analyst_finance_http_status": 403, "finance_receivables_http_status": 200},
    )
    (root / "demo.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=Path(".p7"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--scale", type=int, default=100)
    args = parser.parse_args()
    print(json.dumps(run(args.work.resolve(), args.seed, args.scale), indent=2))
