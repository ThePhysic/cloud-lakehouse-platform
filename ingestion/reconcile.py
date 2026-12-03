"""Reconcile sampled CDC state against a complete source snapshot at the same cutoff."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from contracts.events import validate


def identity(row):
    return row["source_system"], row["entity_type"], row["entity_id"]


def reconstruct(rows):
    state = {}
    revisions = {}
    event_keys = {}
    for row in rows:
        row = validate(row)
        row = {k: v for k, v in row.items() if k != "provenance"}
        key = identity(row)
        revision = (*key, row["entity_version"])
        if revisions.setdefault(revision, row) != row:
            raise ValueError("conflicting_entity_version")
        if event_keys.setdefault(row["event_id"], revision) != revision:
            raise ValueError("conflicting_event_id")
        previous = state.get(key)
        if previous is None or previous["entity_version"] < row["entity_version"]:
            state[key] = row
    return {k: v for k, v in state.items() if v["op"] != "delete"}


def repair(observed, snapshot, retained):
    """Emit only authoritative newer revisions. A missing snapshot key alone cannot authorize deletion."""
    seen = reconstruct(observed)
    saved_deletes = {}
    for row in retained:
        if row["op"] == "delete":
            key = identity(row)
            if (
                key not in saved_deletes
                or row["entity_version"] > saved_deletes[key]["entity_version"]
            ):
                saved_deletes[key] = row
    corrections = []
    expected = reconstruct(snapshot)
    for key in sorted(seen.keys() | expected.keys()):
        before, after = seen.get(key), expected.get(key)
        if before == after:
            continue
        revision = after or saved_deletes.get(key)
        if revision is None or (before and revision["entity_version"] <= before["entity_version"]):
            raise ValueError("investigate_snapshot_version_or_missing_delete")
        corrections.append(revision)
    if reconstruct([*observed, *corrections]) != expected:
        raise ValueError("repair_failed_verification")
    return corrections


def experiment(broker):
    from ingestion.verify_cdc import read, topic_snapshot
    from sources.database import connect, snapshot

    retained = topic_snapshot(broker, "p7.events")
    with connect() as db, TemporaryDirectory() as tmp:
        path = Path(tmp) / "snapshot.jsonl"
        snapshot(db, path)
        reference = read(path)
    if reconstruct(retained) != reconstruct(reference):
        raise AssertionError("CDC archive differs from authoritative current state")
    current_ids = {r["event_id"] for r in reference}

    def current_event(kind, preferred_operation):
        candidates = [
            r for r in retained if r["entity_type"] == kind and r["event_id"] in current_ids
        ]
        return next(
            (r for r in candidates if r["provenance"]["operation"] == preferred_operation),
            candidates[0],
        )

    missing = [
        current_event("payment", "c"),
        current_event("shipment", "u"),
        next(r for r in retained if r["op"] == "delete"),
    ]
    ids = {r["event_id"] for r in missing}
    faulty = [r for r in retained if r["event_id"] not in ids]
    # A one-shipment source can have just one payment. Redeliver another retained
    # business observation in that case and report what was actually duplicated.
    duplicate = next((r for r in faulty if r["entity_type"] == "payment"), faulty[0])
    faulty.append(duplicate)
    corrections = repair(faulty, reference, retained)
    if {r["event_id"] for r in corrections} != ids:
        raise AssertionError("incorrect correction set")
    return {
        "source": "live PostgreSQL snapshot and retained Kafka records",
        "faults": [r["event_type"] for r in missing],
        "duplicate_payment_deliveries_injected": int(duplicate["entity_type"] == "payment"),
        "duplicate_event_type": duplicate["event_type"],
        "repaired_revisions": len(corrections),
        "current_records_after_repair": len(reconstruct([*faulty, *corrections])),
        "source_state_equal": True,
        "scope": "current-state repair at a common cutoff; historical reconstruction uses retained CDC",
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    result = experiment(os.getenv("P7_KAFKA", "127.0.0.1:19092"))
    args.report.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
