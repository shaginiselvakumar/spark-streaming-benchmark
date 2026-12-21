"""Event schema shared by the generator, the Spark job and the measurement tools.

One event = one cleaned NYC yellow-taxi trip, plus two fields added by the generator:
  seq          running number of the event in the run (used to detect loss and duplicates)
  event_ts_ms  wall-clock time (ms) at which the generator created the event (used for latency)
"""

# Columns kept from the TLC yellow-taxi parquet files, with the name used in the event.
SOURCE_TO_EVENT = {
    "tpep_pickup_datetime": "pickup_ts",
    "tpep_dropoff_datetime": "dropoff_ts",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "fare_amount": "fare_amount",
    "tip_amount": "tip_amount",
    "total_amount": "total_amount",
    "payment_type": "payment_type",
}

# Field order of the JSON that is written to the input topic.
EVENT_FIELDS = [
    "event_ts_ms", "seq", "pickup_ts", "dropoff_ts", "pu_location_id", "do_location_id",
    "passenger_count", "trip_distance", "fare_amount", "tip_amount", "total_amount", "payment_type",
]

# Fields of the JSON that the Spark job writes to the output topic.
OUTPUT_FIELDS = [
    "event_ts_ms", "seq", "pu_location_id", "do_location_id", "trip_distance", "fare_amount",
    "tip_amount", "total_amount", "duration_s", "fare_per_mile", "tip_pct", "speed_mph",
]


def spark_input_schema():
    """Spark StructType for the input JSON. Imported lazily so that non-Spark tools need no pyspark."""
    from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                                   StructField, StructType)
    return StructType([
        StructField("event_ts_ms", LongType()),
        StructField("seq", LongType()),
        StructField("pickup_ts", StringType()),
        StructField("dropoff_ts", StringType()),
        StructField("pu_location_id", IntegerType()),
        StructField("do_location_id", IntegerType()),
        StructField("passenger_count", IntegerType()),
        StructField("trip_distance", DoubleType()),
        StructField("fare_amount", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("payment_type", IntegerType()),
    ])
