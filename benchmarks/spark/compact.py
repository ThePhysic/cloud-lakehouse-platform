"""Profile Delta compaction on a new synthetic shipment table, verifying time travel."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from lakehouse.runtime import session


def compact(spark, path, rows, files):
    frame = spark.range(rows, numPartitions=files).selectExpr(
        "id AS shipment_id", "id%37 AS route", "id%11000 AS cost_cents"
    )
    frame.write.format("delta").save(path)
    table = DeltaTable.forPath(spark, path)

    def measure(version):
        snapshot = spark.read.format("delta").option("versionAsOf", version).load(path)
        start = perf_counter()
        result = sorted(
            tuple(r)
            for r in snapshot.groupBy("route").agg(F.count("*"), F.sum("cost_cents")).collect()
        )
        return result, {
            "seconds": round(perf_counter() - start, 4),
            "files": len(snapshot.inputFiles()),
        }

    original, before = measure(0)
    start = perf_counter()
    table.optimize().executeCompaction()
    optimization_seconds = perf_counter() - start
    version = table.history(1).select("version").first().version
    optimized, after = measure(version)
    historical, _ = measure(0)
    assert optimized == original == historical
    return {
        "spark": spark.version,
        "master": spark.sparkContext.master,
        "rows": rows,
        "before": before,
        "after": after,
        "version_after": version,
        "compaction_seconds": round(optimization_seconds, 4),
        "same_37_route_totals": True,
        "precompaction_time_travel_verified": True,
        "measurement": "one scan per version; warm cache differences preclude speedup inference",
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--rows", type=int, default=120000)
    cli.add_argument("--files", type=int, default=24)
    args = cli.parse_args()
    if args.rows < 37 or args.files < 2:
        cli.error("require at least 37 rows and two files")
    spark = session("P7 file compaction")
    try:
        with TemporaryDirectory() as tmp:
            result = compact(spark, tmp + "/shipments", args.rows, args.files)
        args.output.write_text(json.dumps(result, indent=2) + "\n")
    finally:
        spark.stop()
