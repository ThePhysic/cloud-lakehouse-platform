"""Exercise incremental correction, financial gates, full rebuild equivalence and replay."""

from __future__ import annotations

import argparse
import csv
import json
import platform
import time
from importlib.metadata import version
from pathlib import Path

import duckdb

from contracts.events import event_id_for
from sources.generate import generate
from warehouse.common import ControlFailure, write_json
from warehouse.run import publish


def run(root, scale=100, seed=42):
    root = Path(root)
    root.mkdir(parents=True, exist_ok=False)
    source, state = root / "source", root / "incremental"
    ground_truth = generate(source, seed, scale)
    report = {
        "seed": seed,
        "scale": scale,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "duckdb": duckdb.__version__,
        "dbt_core": version("dbt-core"),
        "dbt_duckdb": version("dbt-duckdb"),
        "trials": {},
        "cache": "OS cache uncontrolled; fresh experiment state",
        "measurement": "One end-to-end run per step, including landing, dbt build/tests and CSV export.",
    }

    def trial(name, data, dest, cutoff, oracle, **kwargs):
        start = time.perf_counter()
        result = publish(data, dest, cutoff, oracle, **kwargs)
        report["trials"][name] = {
            "seconds": round(time.perf_counter() - start, 3),
            "release_id": result["release_id"],
            "as_of": result["as_of"],
        }
        return result

    def rows(output, manifest, table):
        path = output / "releases" / manifest["release_id"] / f"{table}.csv"
        with path.open(encoding="utf-8", newline="") as stream:
            return list(csv.DictReader(stream))

    jan_controls, mar_controls = source / "snapshot_oracle.json", source / "oracle.json"
    jan = trial("january_snapshot", source / "snapshot.jsonl", state, "2025-01-31", jan_controls)
    # A financially valid-looking credit shifts receivables. Independent source controls catch the discrepancy.
    changes = [
        json.loads(line)
        for line in (source / "changes.jsonl").read_text(encoding="utf-8").splitlines()
    ]
    with (source / "events.jsonl").open(encoding="utf-8") as history:
        credit = next(
            (row for row in changes if row["entity_type"] == "adjustment"),
            None,
        )
        if credit is None:
            credit = next(
                row for row in map(json.loads, history) if row["entity_type"] == "adjustment"
            )
    balance = ground_truth["invoice_balances_cents"][credit["payload"]["invoice_id"]]
    bad = dict(
        credit,
        entity_id="injected-credit",
        entity_version=1,
        event_id=event_id_for("adjustment", "injected-credit", 1),
        correlation_id="adjustment/injected-credit",
        payload=dict(credit["payload"], amount_cents=-1 if balance > 0 else 1),
    )
    bad["event_time"] = bad["ingested_at"] = "2025-03-28T01:00:00Z"
    candidate = root / "bad.jsonl"
    candidate.write_text(
        "\n".join(json.dumps(row) for row in [*changes, bad]) + "\n", encoding="utf-8"
    )
    try:
        publish(candidate, state, "2025-03-31", mar_controls)
    except ControlFailure as exc:
        report["failed_candidate"] = exc.differences
    else:
        raise AssertionError("unreconciled finance data was published")
    if (
        json.loads((state / "current.json").read_text(encoding="utf-8"))["release_id"]
        != jan["release_id"]
    ):
        raise AssertionError("failed candidate changed published results")
    correction = dict(
        bad,
        entity_version=2,
        event_id=event_id_for("adjustment", "injected-credit", 2),
        event_type="adjustment.delete",
        op="delete",
        payload={},
        event_time="2025-03-29T00:00:00Z",
        ingested_at="2025-03-29T00:00:00Z",
    )
    correction_file = root / "correction.jsonl"
    correction_file.write_text(json.dumps(correction) + "\n", encoding="utf-8")
    inc = trial("incremental_correction", correction_file, state, "2025-03-31", mar_controls)
    complete_history = root / "corrected_full.jsonl"
    complete_history.write_text(
        (source / "events.jsonl").read_text(encoding="utf-8")
        + json.dumps(bad)
        + "\n"
        + json.dumps(correction)
        + "\n",
        encoding="utf-8",
    )
    full = trial(
        "clean_full",
        complete_history,
        root / "rebuilt",
        "2025-03-31",
        mar_controls,
        full_refresh=True,
    )
    replay = trial("replay", complete_history, state, "2025-03-31", mar_controls)
    if not inc["release_id"] == full["release_id"] == replay["release_id"]:
        raise AssertionError("incremental, full reconstruction, or redelivery disagreed")
    report.update(
        verified_products={k: v["rows"] for k, v in inc["products"].items()},
        expected_outstanding_cents=ground_truth["outstanding_cents"],
        membership_mrr_cents=ground_truth["mrr_cents"],
        example_lineage=next(iter(rows(state, inc, "receivable_lineage"))),
        known_plan_correction=next(
            r for r in rows(state, inc, "membership_history") if r["entity_version"] == "3"
        ),
    )
    return report


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--work", type=Path, required=True)
    cli.add_argument("--report", type=Path, required=True)
    cli.add_argument("--scale", type=int, default=100)
    args = cli.parse_args()
    write_json(args.report, run(args.work, args.scale))
