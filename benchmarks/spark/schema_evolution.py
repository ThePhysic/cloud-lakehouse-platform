"""Exercise the shipment v2 optional attribute on a disposable typed Delta projection."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from lakehouse.runtime import session


def experiment(spark, root):
    spark.createDataFrame([("S1", 2400)], "shipment_id string, cost_cents long").write.format(
        "delta"
    ).save(root)
    table = DeltaTable.forPath(spark, root)
    # The existing cents field retains its integer semantics.
    invalid = spark.createDataFrame([("S2", "24.00 USD")], "shipment_id string, cost_cents string")
    try:
        invalid.write.format("delta").mode("append").save(root)
    except AnalysisException:
        pass
    else:
        raise AssertionError("Breaking cost type unexpectedly accepted")
    assert table.history(1).first().version == 0
    spark.sql(f"ALTER TABLE delta.`{root}` ADD COLUMNS (service_level STRING)")
    spark.createDataFrame(
        [("S2", 3200, "priority")], "shipment_id string, cost_cents long, service_level string"
    ).write.format("delta").mode("append").save(root)
    original = spark.read.format("delta").option("versionAsOf", 0).load(root)
    # Re-analyze the projection after DDL. A previously analyzed DataFrame
    # retains its original column list even though the Delta schema has advanced.
    current = spark.read.format("delta").load(root)
    assert original.columns == ["shipment_id", "cost_cents"] and original.count() == 1
    assert current.where("shipment_id='S1'").select("service_level").first()[0] is None
    assert current.where("service_level='priority'").count() == 1
    assert current.agg(F.sum("cost_cents")).first()[0] == 5600
    return {
        "spark": spark.version,
        "master": spark.sparkContext.master,
        "breaking_append_rejected": True,
        "old_columns": original.columns,
        "new_columns": current.columns,
        "historical_rows": 1,
        "v2_rows": current.count(),
        "total_cost_cents": 5600,
        "versions": sorted(
            (
                {"version": row.version, "operation": row.operation}
                for row in table.history().collect()
            ),
            key=lambda r: r["version"],
        ),
    }


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--output", required=True, type=Path)
    args = cli.parse_args()
    spark = session("P7 shipment schema migration")
    try:
        with TemporaryDirectory() as tmp:
            result = experiment(spark, tmp + "/shipments")
        args.output.write_text(json.dumps(result, indent=2) + "\n")
    finally:
        spark.stop()
