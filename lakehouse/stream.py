"""Independent stream checkpoints for landing, quarantine, CDC and shipment state."""

from __future__ import annotations

import json
from contextlib import ExitStack

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from lakehouse.records import KEY, VERSION, canonical_payload, decode, latest


@F.udf(StringType())
def contract_issue(value):
    from contracts.events import ContractError, validate

    try:
        validate(json.loads(value))
    except ContractError as exc:
        return str(exc)
    except (TypeError, ValueError, RecursionError):
        return "invalid_json"
    return None


def stream_input(spark, input_path: str | None, kafka: str | None, kafka_options=None):
    if kafka:
        source = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", kafka)
            .option("subscribe", "p7.events")
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .options(**(kafka_options or {}))
            .load()
        )
        return source.selectExpr(
            "CAST(value AS STRING) AS value", "concat(topic, ':', partition, ':', offset) AS origin"
        )
    return (
        spark.readStream.format("text")
        .option("pathGlobFilter", "*.jsonl")
        .option("maxFilesPerTrigger", 1)
        .load(input_path)
        .select("value", F.input_file_name().alias("origin"))
    )


def delta_stream(spark, path):
    return spark.readStream.format("delta").load(path)


def run_query(writer, checkpoint):
    query = writer.option("checkpointLocation", checkpoint).trigger(availableNow=True).start()
    query.awaitTermination()
    # Keep byte offsets, watermark drops, input counts, batch duration and state size.
    return [json.loads(p.json) if hasattr(p, "json") else p for p in query.recentProgress]


def ensure_table(frame, path):
    if not DeltaTable.isDeltaTable(frame.sparkSession, path):
        frame.limit(0).write.format("delta").mode("ignore").save(path)
    return DeltaTable.forPath(frame.sparkSession, path)


def join_keys(cols):
    return " AND ".join(f"t.{col}=s.{col}" for col in cols)


def observation_identities(frame):
    # Compare persisted envelope fields, including on older tables whose semantic_hash
    # covers only business payload. Keep timestamp microseconds and ignore transport metadata.
    document = F.struct(
        *VERSION,
        "event_id",
        "event_type",
        "schema_version",
        "correlation_id",
        "op",
        F.unix_micros("event_time").alias("event_us"),
        F.unix_micros("ingested_at").alias("observed_us"),
        F.array_sort(F.map_entries(canonical_payload())).alias("payload"),
    )
    keys = F.array(F.to_json(F.struct("event_id")), F.to_json(F.struct(*VERSION)))
    return frame.select(
        F.explode(keys).alias("identity"), F.sha2(F.to_json(document), 256).alias("digest")
    )


def apply_changes(frame, root, *, fail_after_history=False):
    frame = frame.cache()
    try:
        history_path = root + "/silver/history"
        history = ensure_table(frame, history_path)
        batch = (
            observation_identities(frame)
            .groupBy("identity")
            .agg(F.min("digest").alias("first"), F.max("digest").alias("last"))
        )
        retained = observation_identities(history.toDF())
        if (
            batch.join(retained, "identity", "left")
            .where("first != last OR first != digest")
            .take(1)
        ):
            raise ValueError("Conflicting event ID or entity version; inspect restricted Bronze")
        versions = Window.partitionBy(*VERSION).orderBy("landed_at", "origin")
        incoming = frame.withColumn("rn", F.row_number().over(versions)).where("rn=1").drop("rn")
        (
            history.alias("t")
            .merge(incoming.alias("s"), join_keys(VERSION))
            .whenNotMatchedInsertAll()
            .execute()
        )
        if fail_after_history:
            raise RuntimeError("Injected interruption after history commit")
        # Retain delete versions in current to prevent resurrection by old observations.
        current = ensure_table(frame, root + "/silver/current")
        (
            current.alias("t")
            .merge(latest(incoming).alias("s"), join_keys(KEY))
            .whenMatchedUpdateAll(condition="s.entity_version > t.entity_version")
            .whenNotMatchedInsertAll()
            .execute()
        )
    finally:
        frame.unpersist()


def process(
    spark,
    root,
    *,
    input_path=None,
    kafka=None,
    kafka_options=None,
    fail_after_history=False,
    continuous=False,
):
    checkpoint = root + "/checkpoints/v1"
    bronze = root + "/bronze/events"
    running = []

    def launch(writer, name):
        location = checkpoint + "/" + name
        if not continuous:
            return run_query(writer, location)
        query = (
            writer.option("checkpointLocation", location)
            .trigger(processingTime="10 seconds")
            .start()
        )
        running.append(query)
        supervisor.callback(query.stop)
        return query

    raw = stream_input(spark, input_path, kafka, kafka_options)
    landed = (
        decode(raw)
        .withColumn("issue", contract_issue("value"))
        .withColumn("landed_at", F.current_timestamp())
    )
    if continuous:
        ensure_table(spark.createDataFrame([], landed.schema), bronze)
    with ExitStack() as supervisor:
        land = launch(landed.writeStream.format("delta").option("path", bronze), "bronze")
        stream = delta_stream(spark, bronze)
        invalid = stream.where("NOT valid OR issue IS NOT NULL").select(
            "origin",
            "event_id",
            "landed_at",
            F.coalesce("issue", F.lit("invalid_envelope")).alias("rule"),
            F.sha2("value", 256).alias("raw_sha256"),
        )
        quarantined = launch(
            invalid.writeStream.format("delta").option("path", root + "/quarantine"), "quarantine"
        )
        accepted = stream.where("valid AND issue IS NULL").drop("value", "valid", "issue")
        silver = launch(
            accepted.writeStream.foreachBatch(
                lambda df, _: apply_changes(df, root, fail_after_history=fail_after_history)
            ),
            "silver",
        )
        operational = (
            accepted.where("entity_type='shipment'")
            .withWatermark("event_time", "2 days")
            .dropDuplicatesWithinWatermark(["source_system", "event_id"])
            .select(
                "source_system",
                "entity_id",
                "entity_version",
                "event_id",
                "event_time",
                "ingested_at",
                "landed_at",
                "op",
                "payload",
                F.current_timestamp().alias("visible_at"),
            )
        )
        live = launch(
            operational.writeStream.format("delta").option(
                "path", root + "/operational/shipment_events"
            ),
            "shipment-events",
        )
        if continuous:
            while all(query.isActive for query in running):
                running[0].awaitTermination(1)
            for query in running:
                if not query.isActive:
                    query.awaitTermination()
        return {"bronze": land, "quarantine": quarantined, "silver": silver, "operational": live}
