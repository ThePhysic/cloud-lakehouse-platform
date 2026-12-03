"""Measure shipment enrichment and date scans with independently checked counts."""

import argparse
import hashlib
import json
import os
import platform
import statistics
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def metrics(node):
    measured = []
    iterator = node.metrics().iterator()
    while iterator.hasNext():
        entry = iterator.next()
        measured.append({"node": node.nodeName(), "key": entry._1(), "value": entry._2().value()})
    children = node.children().iterator()
    while children.hasNext():
        measured.extend(metrics(children.next()))
    return measured


def execute(frame):
    start = perf_counter()
    result = sorted(tuple(r) for r in frame.collect())
    elapsed = perf_counter() - start
    plan = frame._jdf.queryExecution().executedPlan()
    digest = hashlib.sha256(json.dumps(result).encode()).hexdigest()
    return (
        {"seconds": round(elapsed, 4), "sha256": digest, "metrics": metrics(plan)},
        str(plan),
        result,
    )


def benchmark(spark, directory, rows, repeats):
    # A hot customer represents roughly half of activity. IDs, not scheduler
    # randomness, determine key distribution, dates, and exact expected counts.
    fact = spark.range(rows, numPartitions=8).select(
        "id",
        F.expr("IF(id%2=0,0,cast(id%1009 as int))").alias("customer"),
        F.expr("cast(id%16 as int)").alias("day"),
        F.expr("id%10000").alias("cost"),
    )
    flat, organized = (str(Path(directory) / t) for t in ("flat", "date"))
    fact.write.parquet(flat)
    fact.repartition(16, "day").write.partitionBy("day").parquet(organized)
    dim = spark.range(1009).selectExpr("id as customer", "id%5 as segment")

    def enrich(broadcast):
        lookup = F.broadcast(dim) if broadcast else dim.hint("merge")
        return (
            spark.read.parquet(flat)
            .join(lookup, "customer")
            .groupBy("segment")
            .agg(F.count("*").alias("shipments"), F.sum("cost").alias("amount"))
        )

    def scan(path):
        return (
            spark.read.parquet(path)
            .where("day=3")
            .groupBy("day")
            .agg(F.count("*").alias("shipments"), F.sum("cost").alias("amount"))
        )

    workloads = {
        "customer_join": (lambda: enrich(False), lambda: enrich(True)),
        "date_scan": (lambda: scan(flat), lambda: scan(organized)),
    }
    report = {}
    for name, queries in workloads.items():
        variants = [{"runs": []}, {"runs": []}]
        expected = rows if name == "customer_join" else (rows + 12) // 16
        for repeat in range(repeats + 1):
            order = (0, 1) if repeat % 2 == 0 else (1, 0)
            for idx in order:
                run, plan, result = execute(queries[idx]())
                assert sum(r[1] for r in result) == expected
                if repeat:
                    variants[idx]["runs"].append(run)
                variants[idx]["physical_plan"] = plan
        hashes = {run["sha256"] for v in variants for run in v["runs"]}
        assert len(hashes) == 1, f"{name} changed business output"
        for v in variants:
            v["median_seconds"] = statistics.median(run["seconds"] for run in v["runs"])
        report[name] = dict(zip(("baseline", "optimized"), variants))
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rows", type=int, default=1200000)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.rows < 16 or args.repeats < 1:
        parser.error("require at least 16 records and one measured repetition")
    spark = (
        SparkSession.builder.master(os.getenv("P7_SPARK_MASTER", "local[2]"))
        .appName("p7-logistics-bench")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.sql.adaptive.enabled", "false")
        .config("spark.sql.autoBroadcastJoinThreshold", "-1")
        .config("spark.sql.codegen.wholeStage", "false")
        .getOrCreate()
    )
    try:
        with TemporaryDirectory() as directory:
            result = benchmark(spark, directory, args.rows, args.repeats)
        evidence = {
            "spark": spark.version,
            "master": spark.sparkContext.master,
            "platform": platform.platform(),
            "python": platform.python_version(),
            "processor": platform.processor(),
            "jvm": spark._jvm.java.lang.System.getProperty("java.version"),
            "logical_cpus_visible": os.cpu_count(),
            "rows": args.rows,
            "input_partitions": 8,
            "shuffle_partitions": 12,
            "file_format": "snappy Parquet",
            "cache": "no Spark caching; one warm-up pair; OS cache warm; alternating order",
            "measurement": "collect to driver, excluding fixture creation and post-run metric collection",
            "repetitions": args.repeats,
            "experiments": result,
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(evidence, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
