"""The streaming query logic, written once and used by every Spark run.

Only 'map-like' operations are used (parse, select, arithmetic). Spark's continuous mode accepts
nothing else, so keeping the query this simple lets micro-batch and continuous mode run exactly
the same logic. No processing-time functions (current_timestamp) are used for the same reason;
latency is measured outside Spark, from the output topic.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from bd31.schema import OUTPUT_FIELDS, spark_input_schema


def parse_and_transform(raw: DataFrame, value_col: str = "value") -> DataFrame:
    """raw has a column holding the JSON text (string or binary). Returns a DataFrame with one
    column `value` (JSON string of the output event), ready for the Kafka sink."""
    ev = raw.select(F.from_json(F.col(value_col).cast("string"), spark_input_schema()).alias("e")).select("e.*")

    pickup = F.to_timestamp("pickup_ts")
    dropoff = F.to_timestamp("dropoff_ts")
    duration = F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)

    out = ev.select(
        "event_ts_ms", "seq", "pu_location_id", "do_location_id", "trip_distance",
        "fare_amount", "tip_amount", "total_amount",
        duration.alias("duration_s"),
        F.when(F.col("trip_distance") > 0, F.round(F.col("fare_amount") / F.col("trip_distance"), 2)).alias("fare_per_mile"),
        F.when(F.col("fare_amount") > 0, F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 1)).alias("tip_pct"),
        F.when(duration > 0, F.round(F.col("trip_distance") / (duration / 3600.0), 1)).alias("speed_mph"),
    )
    return out.select(F.to_json(F.struct(*OUTPUT_FIELDS)).alias("value"))
