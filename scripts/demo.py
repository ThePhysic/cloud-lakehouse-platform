"""Run the portable membership, finance, governed API and ML demonstration."""

import argparse
import json
import secrets
import socket
import sys
import time
from contextlib import closing, contextmanager
from datetime import date
from http.server import ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import httpx
import uvicorn

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from api.app import create_app
from ingestion.batch import ingest_api, ingest_file, open_landing
from ml.train import InsufficientTrainingData, train
from orchestration.interval import seal, validate
from sources.api import handler
from sources.generate import generate, write_lines
from warehouse.run import publish


@contextmanager
def serve(app):
    """Bind an ephemeral loopback port and exercise the same HTTP server as the runbook."""
    server = uvicorn.Server(uvicorn.Config(app, log_level="warning"))
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        thread = Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        thread.start()
        try:
            deadline = time.monotonic() + 15
            while not server.started:
                if not thread.is_alive() or time.monotonic() >= deadline:
                    raise RuntimeError("Local analytical API failed readiness")
                time.sleep(0.025)
            with httpx.Client(
                base_url=f"http://127.0.0.1:{listener.getsockname()[1]}", trust_env=False
            ) as client:
                yield client
        finally:
            server.should_exit = True
            thread.join(timeout=10)
            if thread.is_alive():
                raise RuntimeError("Local analytical API did not stop")


def run(root, seed, scale):
    day = date(2025, 3, 31)
    source = root / "source"
    if (source / "oracle.json").exists():
        previous = json.loads((source / "oracle.json").read_text(encoding="utf-8"))
        if (previous["seed"], previous["scale"]) != (seed, scale):
            raise ValueError("Choose a separate work directory for a different seed or scale")
    generate(source, seed, scale)
    metadata = json.loads((source / "manifest.json").read_text())
    token = secrets.token_urlsafe(32)
    landed = root / "landed.jsonl"
    with closing(open_landing(root / "landing.sqlite")) as db:
        ingest_file(db, "snapshot", source / "snapshot.jsonl", metadata["snapshot"]["sha256"])
        with ThreadingHTTPServer(
            ("127.0.0.1", 0), handler(source / "changes.jsonl", token)
        ) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                pages = ingest_api(
                    db,
                    "operational_changes",
                    f"http://127.0.0.1:{server.server_port}/v1/events",
                    token,
                )
            finally:
                server.shutdown()
                thread.join()
        quarantined = db.execute("select count(*) from quarantine").fetchone()[0]
        if quarantined:
            raise ValueError(
                f"{quarantined} quarantined rows require investigation before this demonstration can publish"
            )
        write_lines(
            landed,
            (
                json.loads(row[0])
                for row in db.execute("select document from events order by rowid")
            ),
        )
    delivery = seal(landed, source / "oracle.json", root, day)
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

    with serve(app) as client:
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
    try:
        ml = {"status": "trained", **train(state, (root / "mlruns").resolve().as_uri())}
    except InsufficientTrainingData as exc:
        ml = {"status": "insufficient_data", "reason": str(exc)}
    result = dict(
        seed=seed,
        scale=scale,
        delivery=delivery,
        api_pages=pages,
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
