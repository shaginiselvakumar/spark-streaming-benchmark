"""Five-minute taxi pickup counts. Replay in pickup order for event-time windows."""
from pyspark.sql import functions as F
from bd31.schema import spark_input_schema


def counts(df):
    return (df.groupBy(F.window("pickup", "5 minutes"), "pu_location_id")
            .count().select(F.col("window.start").alias("start"), "pu_location_id", "count"))


def stream_windows(raw):
    events = raw.select(F.from_json(F.col("value").cast("string"), spark_input_schema()).alias("e"))
    timed = events.where("e.seq >= 0").select(F.to_timestamp("e.pickup_ts").alias("pickup"),
                                            F.col("e.pu_location_id").alias("pu_location_id"))
    return counts(timed.withWatermark("pickup", "10 minutes")).select(
        F.to_json(F.struct("start", "pu_location_id", "count")).alias("value"))


def validate(path):
    import pandas as pd
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master("local[2]").config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","2").getOrCreate())
    try:
        trips = pd.read_parquet(path, columns=["pickup_ts", "pu_location_id"])
        trips["pickup"] = pd.to_datetime(trips.pickup_ts)
        expected = trips.groupby([trips.pickup.dt.floor("5min"), "pu_location_id"]).size()
        rows = list(zip(trips.pickup.dt.strftime("%Y-%m-%d %H:%M:%S"), trips.pu_location_id.astype(int)))
        data = spark.createDataFrame(rows, "stamp string, pu_location_id long").selectExpr(
            "cast(stamp as timestamp) as pickup", "pu_location_id")
        result = counts(data).selectExpr("cast(start as string) as stamp","pu_location_id","count").collect()
        got = {(pd.Timestamp(r.stamp),r.pu_location_id):r["count"] for r in result}
        assert got == expected.to_dict()
        stream = spark.readStream.format("rate").load().selectExpr("cast(value as string) as value")
        assert stream_windows(stream).isStreaming
        print(f"Static Spark vs pandas: {len(trips)} trips, {len(got)} zone-window pairs, {sum(got.values())} counted, zero differences. Streaming plan constructed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    import sys
    validate(sys.argv[1])
