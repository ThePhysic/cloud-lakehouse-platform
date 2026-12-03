"""Business products built from a pinned Silver history version."""

from __future__ import annotations

from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.records import as_of, payload_rows


def products(state: DataFrame, cutoff: str):
    at = F.lit(cutoff).cast("timestamp")
    state = state.where("source_system = 'pg.logistics'")
    shipment = payload_rows(
        state,
        "shipment",
        promised_at="timestamp",
        delivered_at="timestamp",
        dispatched_at="timestamp",
        status="string",
        carrier_id="string",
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
            """amount_cents IS NULL OR amount_cents <= 0 OR currency IS NULL
                 OR currency NOT RLIKE '^[A-Z]{3}$' OR issued_at IS NULL OR due_at < issued_at
                 OR due_at IS NULL OR customer_id IS NULL OR shipment_id IS NULL""",
            "invalid_invoice",
        ),
        failures(
            pay,
            """amount_cents IS NULL OR amount_cents <= 0 OR currency IS NULL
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
    inv = inv.where(F.col("issued_at") <= at)
    pay = pay.where(F.col("received_at") <= at)
    alloc = alloc.where(F.col("allocated_at") <= at)
    adj = adj.where(F.col("effective_at") <= at)
    posted = alloc.join(
        inv.select(F.col("entity_id").alias("invoice_id"), F.col("currency").alias("ic")),
        "invoice_id",
        "left",
    ).join(
        pay.select(F.col("entity_id").alias("payment_id"), F.col("currency").alias("pc")),
        "payment_id",
        "left",
    )
    issues.append(
        failures(
            posted, "ic IS NULL OR pc IS NULL OR ic != pc", "unmatched_or_cross_currency_allocation"
        )
    )
    posted_pay = alloc.groupBy("payment_id").agg(F.sum("amount_cents").alias("applied"))
    payment_checks = pay.join(posted_pay, pay.entity_id == posted_pay.payment_id, "left")
    issues.append(
        failures(payment_checks, "applied IS NULL OR applied != amount_cents", "unbalanced_payment")
    )
    missing = adj.join(
        inv.select(F.col("entity_id").alias("invoice_id")), "invoice_id", "left_anti"
    )
    issues.append(failures(missing, "true", "unmatched_adjustment"))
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
    counts = shipment.agg(
        F.count("*").alias("shipment_count"),
        F.count_if(F.expr("status='delivered'")).alias("completed"),
        F.count_if(F.expr("status='delivered' AND delivered_at<=promised_at")).alias("on_time"),
    )
    balances = over.select("invoice_id", "currency", "outstanding_cents")
    payments = pay.agg(F.coalesce(F.sum("amount_cents"), F.lit(0)).alias("total"))
    return counts, balances, errors, payments


def publish(spark, root: str, cutoff: str, oracle: dict) -> dict:
    if oracle["as_of"] != cutoff:
        raise ValueError("Oracle and product cutoff must match")
    history = root + "/silver/history"
    hist_version = DeltaTable.forPath(spark, history).history(1).select("version").first()[0]
    state = as_of(
        spark.read.format("delta").option("versionAsOf", hist_version).load(history), cutoff
    ).cache()
    release = uuid4().hex
    export = f"{root}/exports/{release}"
    try:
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
            [(k, int(v)) for k, v in oracle["invoice_balances_cents"].items()],
            "invoice_id string, expected long",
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
        }
        spark.createDataFrame([manifest]).withColumn(
            "published_at", F.current_timestamp()
        ).write.format("delta").mode("append").save(root + "/publications")
        return manifest
    finally:
        state.unpersist()
