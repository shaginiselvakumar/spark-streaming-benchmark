"""Create the golden vectors: input events and the output the Spark query produces for them.
The Java engines (Flink, Kafka Streams) must reproduce exactly this output; see TripTransformTest.
Run:  PYTHONPATH=src python tests/make_golden.py
"""
import json
from pathlib import Path

from pyspark.sql import SparkSession

from bd31.transform import parse_and_transform

OUT = Path(__file__).resolve().parents[1] / "engines/src/test/resources/transform_vectors.jsonl"


def ev(seq, **kw):
    base = {"event_ts_ms": 1700000000000 + seq, "seq": seq, "pickup_ts": "2024-01-01 10:00:00",
            "dropoff_ts": "2024-01-01 10:20:00", "pu_location_id": 161, "do_location_id": 236,
            "passenger_count": 1, "trip_distance": 3.0, "fare_amount": 15.0, "tip_amount": 3.0,
            "total_amount": 21.0, "payment_type": 1}
    base.update(kw)
    return json.dumps(base, separators=(",", ":"))


CASES = [
    ev(1),
    ev(2, trip_distance=0.0),                                  # no fare_per_mile
    ev(3, fare_amount=0.0, total_amount=3.0),                  # no tip_pct
    ev(4, dropoff_ts="2024-01-01 10:00:00"),                   # duration 0: no speed
    ev(5, dropoff_ts="2024-01-01 09:00:00"),                   # negative duration: no speed
    ev(6, trip_distance=1.37, fare_amount=9.3, tip_amount=1.0),            # rounding
    ev(7, trip_distance=2.0, fare_amount=5.0, tip_amount=0.0),             # zero tip
    ev(8, trip_distance=0.35, fare_amount=4.5, tip_amount=0.9, dropoff_ts="2024-01-01 10:03:07"),
    ev(9, trip_distance=100.0, fare_amount=499.99, tip_amount=99.99, dropoff_ts="2024-01-01 15:59:59"),
    ev(10, trip_distance=0.1, fare_amount=2.5, tip_amount=0.01, dropoff_ts="2024-01-01 10:00:01"),
    ev(11, trip_distance=7.25, fare_amount=31.15, tip_amount=6.23, dropoff_ts="2024-01-01 10:41:09"),
    ev(12, trip_distance=1.005, fare_amount=10.0, tip_amount=1.0),         # .005 style half cases
    ev(13, trip_distance=4.0, fare_amount=10.025, tip_amount=1.0),
    '{"event_ts_ms":1700000000014,"seq":14,"pickup_ts":"2024-01-01 10:00:00"}',          # missing fields
    '{"seq":15,"event_ts_ms":1700000000015,"pickup_ts":"bad","dropoff_ts":"worse","trip_distance":2.0,"fare_amount":8.0,"tip_amount":2.0,"total_amount":10.0}',
    "not json",
    "",
]

if __name__ == "__main__":
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    df = spark.createDataFrame([(c,) for c in CASES], ["value"])
    out = [r.value for r in parse_and_transform(df).collect()]      # same order as input (single partition)
    spark.stop()
    OUT.parent.mkdir(parents=True, exist_ok=True)
    with open(OUT, "w") as f:
        for i, o in zip(CASES, out):
            f.write(json.dumps({"input": i, "expected": o}) + "\n")
    print(f"wrote {len(CASES)} vectors to {OUT}")
