"""Interpret canonical source envelopes with native Spark expressions."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from contracts.events import FIELDS

ENVELOPE = """
    event_id STRING, event_type STRING, source_system STRING, schema_version INT,
    entity_type STRING, entity_id STRING, entity_version BIGINT, event_time STRING,
    ingested_at STRING, correlation_id STRING, op STRING, payload MAP<STRING,STRING>
"""
KEY = ["source_system", "entity_type", "entity_id"]
VERSION = [*KEY, "entity_version"]
TIME_FIELDS = tuple(
    sorted(
        {
            field
            for fields in FIELDS.values()
            for field, kind in fields.items()
            if kind.startswith("time")
        }
    )
)


def canonical_payload():
    """Match the UTC timestamp text returned by the shared source contract."""

    def normalize(key, value):
        formatted = F.date_format(F.try_to_timestamp(value), "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'")
        return F.when(
            key.isin(*TIME_FIELDS), F.regexp_replace(formatted, r"\.000000Z$", "Z")
        ).otherwise(value)

    return F.transform_values("payload", normalize)


def decode(raw: DataFrame) -> DataFrame:
    frame = raw.withColumn("e", F.from_json("value", ENVELOPE)).select("*", "e.*").drop("e")
    for field in ("event_time", "ingested_at"):
        frame = frame.withColumn(field, F.try_to_timestamp(field))
    frame = frame.withColumn("payload", canonical_payload())
    valid = (F.col("entity_version") > 0) & F.col("op").isin("upsert", "delete")
    for field in (
        "event_id",
        "event_type",
        "source_system",
        "entity_type",
        "entity_id",
        "correlation_id",
    ):
        valid = valid & (F.length(F.trim(field)) > 0)
    valid = (
        valid
        & F.col("schema_version").isin(1, 2)
        & F.col("event_time").isNotNull()
        & F.col("ingested_at").isNotNull()
        & (F.col("payload").isNotNull() | (F.col("op") == "delete"))
    )
    # Sorting entries keeps JSON key order from creating false version conflicts.
    semantic = F.struct(
        "event_type", "event_time", "op", F.array_sort(F.map_entries("payload")).alias("fields")
    )
    return frame.withColumn("valid", F.coalesce(valid, F.lit(False))).withColumn(
        "semantic_hash", F.sha2(F.to_json(semantic), 256)
    )


def latest(frame: DataFrame) -> DataFrame:
    window = Window.partitionBy(*KEY).orderBy(F.desc("entity_version"))
    return frame.withColumn("_rn", F.row_number().over(window)).where("_rn=1").drop("_rn")


def known_at(history: DataFrame, cutoff: str) -> DataFrame:
    boundary = F.lit(cutoff).cast("timestamp")
    return history.filter((F.col("event_time") <= boundary) & (F.col("ingested_at") <= boundary))


def as_of(history: DataFrame, cutoff: str) -> DataFrame:
    return latest(known_at(history, cutoff)).where("op='upsert'")


def payload_rows(state: DataFrame, entity: str, **fields: str) -> DataFrame:
    # Financial integers are widened before aggregation. Invalid conversions stay
    # null and fail the product quality gate rather than becoming zero.
    return state.filter(F.col("entity_type") == entity).select(
        "entity_id",
        "source_system",
        "event_id",
        "entity_version",
        "event_time",
        "ingested_at",
        *(
            F.expr(f"try_cast(payload['{key}'] as {kind})").alias(key)
            for key, kind in fields.items()
        ),
    )
