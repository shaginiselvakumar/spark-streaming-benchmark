"""Spark tests: need pyspark and Java. Skipped automatically if pyspark is missing."""
import json
import subprocess
import sys
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[1]").appName("bd31-test")
         .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def _event(seq, dist=3.0, fare=15.0, tip=3.0, pick="2024-01-01 10:00:00", drop="2024-01-01 10:20:00"):
    return json.dumps({"event_ts_ms": 1000 + seq, "seq": seq, "pickup_ts": pick, "dropoff_ts": drop,
                       "pu_location_id": 161, "do_location_id": 236, "passenger_count": 1, "trip_distance": dist,
                       "fare_amount": fare, "tip_amount": tip, "total_amount": fare + tip, "payment_type": 1})


def test_transform_values(spark):
    from bd31.transform import parse_and_transform
    df = spark.createDataFrame([(_event(0),), (_event(1, dist=0.0),), ("not json",)], ["value"])
    out = [json.loads(r.value) if r.value else None for r in parse_and_transform(df).collect()]
    a, b = out[0], out[1]
    assert a["seq"] == 0 and a["duration_s"] == 1200
    assert a["fare_per_mile"] == 5.0 and a["tip_pct"] == 20.0 and a["speed_mph"] == 9.0
    assert "fare_per_mile" not in b and "speed_mph" in b and b["speed_mph"] == 0.0   # zero distance: no fare_per_mile
    assert out[2] is not None and "seq" not in out[2]       # malformed input does not crash the query


@pytest.mark.parametrize("mode,trigger", [("micro-batch", "1 second"), ("continuous", "1 second")])
def test_job_runs_in_both_modes_with_rate_source(mode, trigger, tmp_path):
    """Smoke test of the whole job (rate source -> transform -> console) in each execution mode."""
    cmd = [sys.executable, str(ROOT / "src/bd31/spark_job.py"), "--mode", mode, "--source", "rate", "--sink", "console",
           "--trigger", trigger, "--rate", "50", "--duration", "12", "--cores", "2",
           "--checkpoint", str(tmp_path / "ckpt")]
    import os
    env = {**os.environ, "PYTHONPATH": str(ROOT / "src")}
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=240, env=env)
    out = res.stdout + res.stderr
    assert res.returncode == 0, out[-3000:]
    assert "[bd31] stopped" in out
    assert '"fare_per_mile":5.0' in out.replace(" ", ""), out[-3000:]     # transformed rows reached the sink
