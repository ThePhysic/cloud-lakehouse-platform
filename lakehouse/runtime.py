"""Shared Spark configuration; managed jobs retain their cluster settings."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def session(name: str, *, kafka: bool = False) -> SparkSession:
    builder = SparkSession.builder.appName(name).config("spark.sql.session.timeZone", "UTC")
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        return builder.getOrCreate()
    from delta import configure_spark_with_delta_pip

    builder = (
        builder.master(os.environ.get("P7_SPARK_MASTER", "local[2]"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.jars.repositories", "https://repo.maven.apache.org/maven2")
    )
    packages = ["org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"] if kafka else []
    return configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
