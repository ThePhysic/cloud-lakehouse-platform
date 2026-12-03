"""Exercise the Glue job's portable transformation body on local Apache Spark."""

import json
import hashlib
from unittest.mock import patch

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import SparkSession

from cloud.glue_job import COLUMNS, write_parquet
from sources.generate import generate


def test_json_decoder_depth_failure_is_a_quarantinable_record():
    from cloud.glue_job import normalize
    from lakehouse.stream import contract_issue

    record = '{"source":"fixture"}'
    with patch("json.loads", side_effect=RecursionError):
        assert normalize(record) == (
            False,
            (hashlib.sha256(record.encode()).hexdigest(), "invalid_json"),
        )
        assert contract_issue.func(record) == "invalid_json"


def test_parquet_copy_contract_and_quarantine(tmp_path):
    spark = SparkSession.builder.master("local[2]").appName("p7-glue-export-test").getOrCreate()
    try:
        source = tmp_path / "fixture"
        generate(source, seed=4, scale=5)
        raw = source / "events.jsonl"
        lines = raw.read_text().splitlines()
        output = str(tmp_path / "good")
        write_parquet(spark, str(raw), output, str(tmp_path / "quarantine"), len(lines))
        rows = spark.read.parquet(output)
        assert rows.columns == list(COLUMNS)
        assert rows.count() == len(lines)
        restored = {r.event_id: json.loads(r.payload_json) for r in rows.collect()}
        assert restored == {r["event_id"]: r["payload"] for r in map(json.loads, lines)}
        raw.write_text(lines[0] + "\n" + "broken\n")
        invalid = str(tmp_path / "invalid")
        with pytest.raises(ValueError, match="Quarantined"):
            write_parquet(spark, str(raw), str(tmp_path / "unpublished"), invalid, 2)
        assert spark.read.parquet(invalid).select("reason").first()[0] == "invalid_json"
        assert not (tmp_path / "unpublished").exists()
    finally:
        spark.stop()
