"""Compare a gzip source CSV and a typed Snappy Parquet projection at equal business grain."""

import argparse
import json
import statistics
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from benchmarks.spark.shipments import execute


def compare(spark, directory, rows, repeats):
    data = spark.range(rows, numPartitions=4).selectExpr(
        "id AS shipment_id",
        "id%16 AS event_day",
        "id%1009 AS customer_id",
        "id%10000 AS cost_cents",
        "concat('freight-',cast(id as string)) AS reference",
    )
    csv = str(Path(directory) / "csv")
    parquet = str(Path(directory) / "parquet")
    data.write.option("header", True).option("compression", "gzip").csv(csv)
    data.write.option("compression", "snappy").parquet(parquet)
    paths = {"gzip_csv": csv, "snappy_parquet": parquet}
    observations = {
        name: {
            "stored_bytes": sum(f.stat().st_size for f in Path(path).glob("part-*")),
            "seconds": [],
        }
        for name, path in paths.items()
    }
    results = set()
    for repeat in range(repeats + 1):
        order = list(paths) if repeat % 2 == 0 else list(reversed(paths))
        for name in order:
            source = (
                spark.read.schema(data.schema).option("header", True).csv(csv)
                if name == "gzip_csv"
                else spark.read.parquet(parquet)
            )
            query = (
                source.where("event_day=3")
                .groupBy("event_day")
                .agg(F.count("*").alias("shipments"), F.sum("cost_cents").alias("cost_cents"))
            )
            observation, plan, output = execute(query)
            assert output[0][1] == (rows + 12) // 16
            results.add(observation["sha256"])
            observations[name]["plan"] = plan
            observations[name]["sha256"] = observation["sha256"]
            if repeat:
                observations[name]["seconds"].append(observation["seconds"])
    assert len(results) == 1
    for summary in observations.values():
        summary["median_seconds"] = statistics.median(summary["seconds"])
    return {
        "spark": spark.version,
        "master": spark.sparkContext.master,
        "rows": rows,
        "input_partitions": 4,
        "repetitions": repeats,
        "measurement": "collect() on filtered counts and cents, "
        "warm OS cache, no Spark caching, alternating order, file generation and schema construction excluded",
        "results": observations,
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--rows", type=int, default=600000)
    cli.add_argument("--repeats", type=int, default=3)
    cli.add_argument("--output", type=Path, required=True)
    args = cli.parse_args()
    if args.rows < 16 or args.repeats < 1:
        cli.error("require at least 16 rows and one measured repetition")
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("P7 source vs analytical storage")
        .getOrCreate()
    )
    try:
        with TemporaryDirectory() as tmp:
            result = compare(spark, tmp, args.rows, args.repeats)
        args.output.write_text(json.dumps(result, indent=2) + "\n")
    finally:
        spark.stop()
