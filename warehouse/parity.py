"""Compare equivalent local warehouse and Spark release products at a shared cutoff."""

import argparse
import csv
import json
from pathlib import Path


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
    checked = {}
    for product, columns, key in (
        ("shipments", ("shipment_count", "completed", "on_time"), ()),
        ("receivables", ("invoice_id", "currency", "outstanding_cents"), ("invoice_id",)),
    ):
        expected = read_rows([warehouse_release / f"{product}.csv"], columns, key)
        shards = list((spark_release / product).glob("part-*.csv"))
        if not shards:
            raise ValueError(f"no Spark CSV shards for {product}")
        observed = read_rows(shards, columns, key)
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
