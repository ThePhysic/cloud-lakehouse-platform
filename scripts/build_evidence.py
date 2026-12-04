"""Build the allowlisted static Pages bundle from recorded synthetic runs."""

from __future__ import annotations

import argparse
import json
import re
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPORTS = ROOT / "reports"
IMAGES = (
    "warehouse-powerbi-finance.png",
    "warehouse-powerbi-memberships.png",
    "spark-performance.png",
    "storage-layout.png",
    "social-preview.png",
)
SITE_FILES = ("index.html", "explorer.js", "style.css")


def read(report):
    return json.loads((REPORTS / (report + ".json")).read_text(encoding="utf-8"))


def select(document, *keys):
    return {key: document[key] for key in keys}


def plan(text):
    return re.sub(r"file:/[^\]\s,]+", "[local benchmark fixture]", text)


def performance():
    spark = read("lakehouse-benchmark")
    formats = read("lakehouse-formats")
    layout = read("layout")
    compact = read("lakehouse-compaction")
    trials = {}
    for name, variants in spark["experiments"].items():
        trials[name] = {}
        for label, result in variants.items():
            first = result["runs"][0]
            metrics = first["metrics"]
            trials[name][label] = {
                "median_seconds": result["median_seconds"],
                "run_seconds": [run["seconds"] for run in result["runs"]],
                "result_sha256": first["sha256"],
                "shuffle_bytes": sum(
                    m["value"] for m in metrics if m["key"] == "shuffleBytesWritten"
                ),
                "files": sum(m["value"] for m in metrics if m["key"] == "numFiles"),
                "selected_file_bytes": sum(m["value"] for m in metrics if m["key"] == "filesSize"),
                "plan": plan(result["physical_plan"]),
            }
    return {
        "spark": {
            **select(spark, "rows", "master", "spark", "measurement", "cache", "repetitions"),
            "trials": trials,
        },
        "formats": {
            **select(formats, "rows", "repetitions", "measurement"),
            "results": {
                key: {
                    **select(value, "median_seconds", "stored_bytes", "seconds", "sha256"),
                    "plan": plan(value["plan"]),
                }
                for key, value in formats["results"].items()
            },
        },
        "layout": select(layout, "rows", "repeats", "cache", "duckdb", "threads", "results"),
        "compaction": select(
            compact,
            "rows",
            "before",
            "after",
            "compaction_seconds",
            "same_37_route_totals",
            "precompaction_time_travel_verified",
            "measurement",
        ),
    }


def evidence():
    warehouse = read("warehouse-experiment")
    consumer = read("consumer-demo")
    trace = read("lakehouse-cdc")
    # Historical parity provenance is recorded in the dated warehouse report.
    report = (REPORTS / "warehouse.md").read_text(encoding="utf-8")
    close = re.search(r"Its new release, `([a-f0-9]{64})`, passed the same comparison", report)
    control = re.search(r"shared source control digest was `([a-f0-9]{64})`", report)
    if not close or not control:
        raise ValueError("Missing reviewed cross-engine provenance in reports/warehouse.md")
    return {
        "warehouse": select(
            warehouse,
            "seed",
            "scale",
            "expected_outstanding_cents",
            "failed_candidate",
            "known_plan_correction",
            "membership_mrr_cents",
            "trials",
            "verified_products",
            "measurement",
        ),
        "parity": {
            "invoices": warehouse["verified_products"]["receivables"],
            "warehouse_release": close[1],
            "spark_release": trace["export_release"],
            "cutoff": trace["business_cutoff"],
            "control_digest": control[1],
        },
        "cdc": read("ingestion-cdc"),
        "repair": read("ingestion-repair"),
        "trace": trace,
        "recovery": read("lakehouse-recovery"),
        "consumer": {
            **select(
                consumer, "shipments", "receivable", "source_contributions", "access", "release_id"
            ),
            "ml": select(
                consumer["mlflow"]["metrics"], "model_brier", "baseline_brier", "accuracy"
            ),
        },
        "performance": performance(),
    }


def build(destination):
    destination.mkdir(parents=True, exist_ok=True)
    assets = destination / "assets"
    assets.mkdir(exist_ok=True)
    approved = (
        set(SITE_FILES)
        | {".nojekyll", "shipment-operations.html", "evidence.json"}
        | {f"assets/{name}" for name in IMAGES}
    )
    unexpected = {
        file.relative_to(destination).as_posix()
        for file in destination.rglob("*")
        if (file.is_file() or file.is_symlink())
        and (file.is_symlink() or file.relative_to(destination).as_posix() not in approved)
    }
    if unexpected:
        raise ValueError(f"Unexpected files in Pages output directory: {sorted(unexpected)}")
    for name in SITE_FILES:
        shutil.copyfile(ROOT / "explorer" / name, destination / name)
    for name in IMAGES:
        shutil.copyfile(REPORTS / name, assets / name)
    shutil.copyfile(REPORTS / "lakehouse-operations.html", destination / "shipment-operations.html")
    (destination / "evidence.json").write_text(
        json.dumps(evidence(), indent=2, allow_nan=False) + "\n", encoding="utf-8"
    )
    (destination / ".nojekyll").touch()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "dist" / "explorer")
    build(parser.parse_args().output)
