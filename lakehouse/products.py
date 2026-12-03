"""Business products built from a pinned Silver history version."""

from __future__ import annotations

from decimal import Decimal
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from contracts.controls import control_digest
from contracts.events import LOGISTICS, instant
from lakehouse.records import known_at, latest, payload_rows


def products(state: DataFrame, cutoff: str):
    at = F.lit(cutoff).cast("timestamp")
    shipment = payload_rows(
        state,
        "shipment",
        promised_at="timestamp",
        delivered_at="timestamp",
        dispatched_at="timestamp",
        status="string",
        carrier_id="string",
        customer_id="string",
    )
    inv = payload_rows(
        state,
        "invoice",
        issued_at="timestamp",
        due_at="timestamp",
        currency="string",
        amount_cents="decimal(26,0)",
        customer_id="string",
        shipment_id="string",
    )
    pay = payload_rows(
        state, "payment", received_at="timestamp", currency="string", amount_cents="decimal(26,0)"
    )
    alloc = payload_rows(
        state,
        "allocation",
        payment_id="string",
        invoice_id="string",
        amount_cents="decimal(26,0)",
        allocated_at="timestamp",
    )
    adj = payload_rows(
        state,
        "adjustment",
        invoice_id="string",
        amount_cents="decimal(26,0)",
        effective_at="timestamp",
    )

    def failures(df, condition, rule):
        return df.where(condition).select("entity_id", "event_id", F.lit(rule).alias("rule"))

    issues = [
        failures(
            shipment,
            """status IS NULL OR status NOT IN ('dispatched','delivered')
                 OR promised_at IS NULL OR dispatched_at IS NULL OR carrier_id IS NULL
                 OR ((status='delivered') != (delivered_at IS NOT NULL)) OR delivered_at < dispatched_at""",
            "invalid_shipment",
        ),
        failures(
            inv,
            """amount_cents IS NULL OR amount_cents < 0 OR currency IS NULL
                 OR currency NOT RLIKE '^[A-Z]{3}$' OR issued_at IS NULL OR due_at < issued_at
                 OR due_at IS NULL OR customer_id IS NULL OR shipment_id IS NULL""",
            "invalid_invoice",
        ),
        failures(
            pay,
            """amount_cents IS NULL OR amount_cents < 0 OR currency IS NULL
                 OR currency NOT RLIKE '^[A-Z]{3}$' OR received_at IS NULL""",
            "invalid_payment",
        ),
        failures(
            alloc,
            """amount_cents IS NULL OR amount_cents <= 0 OR allocated_at IS NULL
                 OR payment_id IS NULL OR invoice_id IS NULL""",
            "invalid_allocation",
        ),
        failures(
            adj,
            "amount_cents IS NULL OR effective_at IS NULL OR invoice_id IS NULL",
            "invalid_adjustment",
        ),
    ]
    shipment = shipment.where(F.col("dispatched_at") <= at)
    inv = inv.where(F.col("issued_at") <= at)
    shipment_customer = shipment.select(
        F.col("entity_id").alias("shipment_id"), F.col("customer_id").alias("shipment_customer")
    )
    issues.append(
        failures(
            inv.join(shipment_customer, "shipment_id", "left"),
            "shipment_customer IS NULL OR customer_id != shipment_customer",
            "unmatched_invoice_shipment_or_customer",
        )
    )
    pay = pay.where(F.col("received_at") <= at)
    alloc = alloc.where(F.col("allocated_at") <= at)
    adj = adj.where(F.col("effective_at") <= at)
    posted = alloc.join(
        inv.select(
            F.col("entity_id").alias("invoice_id"), F.col("currency").alias("ic"), "issued_at"
        ),
        "invoice_id",
        "left",
    ).join(
        pay.select(
            F.col("entity_id").alias("payment_id"), F.col("currency").alias("pc"), "received_at"
        ),
        "payment_id",
        "left",
    )
    issues.append(
        failures(
            posted, "ic IS NULL OR pc IS NULL OR ic != pc", "unmatched_or_cross_currency_allocation"
        )
    )
    issues.append(
        failures(
            posted, "allocated_at < received_at OR allocated_at < issued_at", "premature_allocation"
        )
    )
    posted_pay = alloc.groupBy("payment_id").agg(F.sum("amount_cents").alias("applied"))
    payment_checks = pay.join(posted_pay, pay.entity_id == posted_pay.payment_id, "left")
    issues.append(
        failures(payment_checks, "coalesce(applied, 0) != amount_cents", "unbalanced_payment")
    )
    adjustment_checks = adj.join(
        inv.select(F.col("entity_id").alias("invoice_id"), "issued_at"), "invoice_id", "left"
    )
    issues.append(failures(adjustment_checks, "issued_at IS NULL", "unmatched_adjustment"))
    issues.append(failures(adjustment_checks, "effective_at < issued_at", "premature_adjustment"))
    over = (
        inv.withColumnRenamed("entity_id", "invoice_id")
        .join(
            adj.groupBy("invoice_id").agg(F.sum("amount_cents").alias("adjustments")),
            "invoice_id",
            "left",
        )
        .join(
            alloc.groupBy("invoice_id").agg(F.sum("amount_cents").alias("payments")),
            "invoice_id",
            "left",
        )
        .withColumn(
            "outstanding_cents",
            F.expr("amount_cents + coalesce(adjustments,0) - coalesce(payments,0)"),
        )
    )
    issues.append(
        over.where("outstanding_cents < 0").selectExpr(
            "invoice_id AS entity_id", "event_id", "'negative_balance' AS rule"
        )
    )
    errors = issues[0]
    for issue in issues[1:]:
        errors = errors.unionByName(issue)
    completed = (F.col("status") == "delivered") & (F.col("delivered_at") <= at)
    counts = shipment.agg(
        F.count("*").alias("shipment_count"),
        F.count_if(completed).alias("completed"),
        F.count_if(completed & (F.col("delivered_at") <= F.col("promised_at"))).alias("on_time"),
    )
    balances = over.select("invoice_id", "currency", "outstanding_cents")
    payments = pay.agg(F.coalesce(F.sum("amount_cents"), F.lit(0)).alias("total"))
    return counts, balances, errors, payments


def publish(spark, root: str, cutoff: str, oracle: dict) -> dict:
    instant(cutoff)
    if oracle["as_of"] != cutoff:
        raise ValueError("Oracle and product cutoff must match")
    expected_balances = oracle["invoice_balances_cents"]
    if any(type(v) is not int or v < 0 for v in expected_balances.values()):
        raise ValueError("Oracle invoice balances must be nonnegative integer cents")
    if sum(expected_balances.values()) != oracle["outstanding_cents"]:
        raise ValueError("Oracle outstanding total differs from its invoice balances")
    history = root + "/silver/history"
    hist_version = DeltaTable.forPath(spark, history).history(1).select("version").first()[0]
    observations = known_at(
        spark.read.format("delta").option("versionAsOf", hist_version).load(history), cutoff
    ).where(F.col("entity_type").isin(sorted(LOGISTICS)))
    state = latest(observations).where("op='upsert'").cache()
    release = uuid4().hex
    export = f"{root}/exports/{release}"
    try:
        ambiguous = (
            observations.groupBy("entity_type", "entity_id")
            .agg(F.countDistinct("source_system").alias("source_owners"))
            .where("source_owners > 1")
        )
        if ambiguous.take(1):
            ambiguous.write.format("delta").save(f"{root}/quality/{release}")
            raise ValueError(
                f"Multiple source owners for a logistics key; inspect quality/{release}"
            )
        counts, balances, errors, payments = products(state, cutoff)
        issues = errors.take(1)
        if issues:
            errors.write.format("delta").save(f"{root}/quality/{release}")
            raise ValueError(f"Financial or operational rules failed; inspect quality/{release}")
        totals = tuple(counts.first())
        if totals != tuple(
            oracle[name] for name in ("shipment_count", "delivered_count", "on_time_count")
        ):
            raise ValueError("Shipment totals differ from independent oracle")
        if payments.first().total != oracle["payment_total_cents"]:
            raise ValueError("Payment total differs from independent oracle")
        expected = spark.createDataFrame(
            [(k, Decimal(v)) for k, v in expected_balances.items()],
            "invoice_id string, expected decimal(38,0)",
        )
        differences = balances.join(expected, "invoice_id", "full").where(
            "expected IS NULL OR outstanding_cents IS NULL OR outstanding_cents != expected"
        )
        if differences.take(1):
            differences.write.format("delta").save(f"{root}/quality/{release}")
            raise ValueError(f"Invoice balances differ from oracle; inspect quality/{release}")
        for product, frame in (("shipments", counts), ("receivables", balances)):
            gold = f"{root}/gold/{product}"
            frame.withColumn("release", F.lit(release)).write.format("delta").mode("append").save(
                gold
            )
            (
                spark.read.format("delta")
                .load(gold)
                .where(F.col("release") == release)
                .drop("release")
                .write.option("header", True)
                .csv(f"{export}/{product}")
            )
        # The pointer commits only after every product for this immutable release exists.
        manifest = {
            "release": release,
            "cutoff": cutoff,
            "history_version": hist_version,
            "export": export,
            "oracle_checked": True,
            "control_digest": control_digest(oracle),
        }
        committed = spark.createDataFrame([manifest])
        (
            committed.withColumn("published_at", F.current_timestamp())
            .write.format("delta")
            .option("mergeSchema", "true")
            .mode("append")
            .save(root + "/publications")
        )
        # An external CSV reader can verify this candidate only after its Delta marker committed.
        committed.coalesce(1).write.json(f"{export}/release_metadata")
        return manifest
    finally:
        state.unpersist()
