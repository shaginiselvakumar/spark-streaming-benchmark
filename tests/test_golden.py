"""The Spark query must still produce the stored golden output (which the Java engines are checked against)."""
import json
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
GOLDEN = Path(__file__).resolve().parents[1] / "engines/src/test/resources/transform_vectors.jsonl"


def test_spark_query_matches_golden_vectors():
    from pyspark.sql import SparkSession
    from bd31.transform import parse_and_transform
    vectors = [json.loads(l) for l in GOLDEN.read_text().splitlines() if l.strip()]
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = spark.createDataFrame([(v["input"],) for v in vectors], ["value"])
        got = [json.loads(r.value) for r in parse_and_transform(df).collect()]
    finally:
        spark.stop()
    assert got == [json.loads(v["expected"]) for v in vectors]
