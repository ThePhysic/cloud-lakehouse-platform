"""Materialize UC products only for releases whose publication marker committed."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.active()
ROOT = spark.conf.get("p7.lake_root")


def published(product):
    manifests = spark.read.format("delta").load(ROOT + "/publications")
    ordering = Window.partitionBy(F.col("cutoff").cast("timestamp")).orderBy(
        F.desc("history_version"), F.desc("published_at"), "release"
    )
    latest = manifests.withColumn("rn", F.row_number().over(ordering)).where("rn=1").drop("rn")
    return (
        spark.read.format("delta")
        .load(ROOT + "/gold/" + product)
        .join(latest.select("release", "cutoff", "history_version", "published_at"), "release")
    )


@dp.materialized_view(
    name="shipment_performance", comment="One reconciled shipment rollup per source cutoff"
)
@dp.expect_or_fail("counts_ordered", "shipment_count >= completed AND completed >= on_time")
def shipment_performance():
    return published("shipments")


@dp.materialized_view(
    name="invoice_receivables", comment="Restricted balance per invoice, currency and source cutoff"
)
@dp.expect_or_fail("nonnegative_balance", "outstanding_cents >= 0")
def invoice_receivables():
    return published("receivables")


@dp.materialized_view(
    name="carrier_operations", comment="Provisional shipment status at the latest streaming refresh"
)
def carrier_operations():
    source = spark.read.format("delta").load(ROOT + "/operational/shipment_events")
    order = Window.partitionBy("source_system", "entity_id").orderBy(
        F.desc("entity_version"), "event_id"
    )
    return (
        source.withColumn("rn", F.row_number().over(order))
        .where("rn=1 AND op='upsert'")
        .groupBy(F.col("payload")["carrier_id"].alias("carrier_id"))
        .agg(
            F.count("*").alias("shipment_count"),
            F.count_if(F.expr("payload['status']='delivered'")).alias("delivered"),
            F.count_if(
                F.expr(
                    "CAST(payload['delivered_at'] AS TIMESTAMP) > "
                    "CAST(payload['promised_at'] AS TIMESTAMP)"
                )
            ).alias("late_deliveries"),
            F.max("visible_at").alias("last_visible_at"),
        )
    )
