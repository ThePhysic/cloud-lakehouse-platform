"""Compare equivalent local warehouse and Spark release products at a shared cutoff."""

import argparse
import csv
import json
from pathlib import Path

from warehouse.common import sha_file


def read_rows(files, columns, key):
    rows = {}
    for file in files:
        with file.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            if not set(columns) <= set(reader.fieldnames or []):
                raise ValueError(f"missing comparison columns in {file.name}")
            for row in reader:
                identity = tuple(row[c] for c in key)
                if identity in rows:
                    raise ValueError("duplicate business grain in comparison")
                rows[identity] = tuple(row[c] for c in columns)
    return rows


def compare(warehouse_release, spark_release):
    warehouse_release, spark_release = Path(warehouse_release), Path(spark_release)
    manifest = json.loads((warehouse_release / "manifest.json").read_text(encoding="utf-8"))
    metadata = [
        json.loads(line)
        for part in (spark_release / "release_metadata").glob("part-*.json")
        for line in part.read_text(encoding="utf-8").splitlines()
        if line
    ]
    if len(metadata) != 1:
        raise ValueError("expected one Spark release metadata record")
    spark = metadata[0]
    if (
        manifest.get("release_id") != warehouse_release.name
        or spark.get("release") != spark_release.name
        or spark.get("oracle_checked") is not True
        or manifest.get("quality_status") != "passed"
    ):
        raise ValueError("release identity or quality metadata does not match")
    if spark.get("cutoff") != manifest["as_of"] + "T23:59:59.999999Z":
        raise ValueError("releases have different cutoffs")
    if (
        not manifest.get("control_content_digest")
        or spark.get("control_digest") != manifest["control_content_digest"]
    ):
        raise ValueError("releases have different source controls")
    checked = {}
    for product, columns, key in (
        ("shipments", ("shipment_count", "completed", "on_time"), ()),
        ("receivables", ("invoice_id", "currency", "outstanding_cents"), ("invoice_id",)),
    ):
        file = warehouse_release / f"{product}.csv"
        if sha_file(file) != manifest["products"][product]["sha256"]:
            raise ValueError(f"warehouse checksum mismatch for {product}")
        expected = read_rows([file], columns, key)
        shards = list((spark_release / product).glob("part-*.csv"))
        if not shards:
            raise ValueError(f"no Spark CSV shards for {product}")
        observed = read_rows(shards, columns, key)
        if product == "shipments" and len(expected) != 1:
            raise ValueError("shipment aggregate must contain exactly one row")
        if expected != observed:
            raise ValueError(f"{product} differs across warehouse and Spark")
        checked[product] = len(expected)
    return checked


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--warehouse-release", type=Path, required=True)
    cli.add_argument("--spark-release", type=Path, required=True)
    args = cli.parse_args()
    print(json.dumps(compare(args.warehouse_release, args.spark_release)))
