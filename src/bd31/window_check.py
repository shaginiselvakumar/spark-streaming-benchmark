"""Local Structured Streaming verification over the cleaned dataset in bounded files."""
import json
import tempfile
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from bd31.windows import counts


def main():
    spark = (SparkSession.builder.master("local[2]").appName("BD31-window-check")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", 2).getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        with tempfile.TemporaryDirectory() as td:
            source = str(Path(td) / "trips")
            data = (spark.read.parquet("data/processed/trips_clean.parquet")
                    .selectExpr("cast(pickup_ts as timestamp) pickup", "pu_location_id"))
            data.repartition(5).write.parquet(source)
            stream = spark.readStream.schema(data.schema).option("maxFilesPerTrigger", 1).parquet(source)
            # Complete output retains every key so open windows are included in this finite check.
            start = time.monotonic()
            query = (counts(stream).writeStream.format("memory").queryName("observed")
                     .outputMode("complete").option("checkpointLocation", str(Path(td)/"cp"))
                     .trigger(availableNow=True).start())
            if not query.awaitTermination(900):
                query.stop()
                raise TimeoutError("Window query timed out")
            elapsed = time.monotonic() - start
            observed = spark.table("observed")
            reference = data.groupBy(F.expr("floor(unix_timestamp(pickup)/300)").alias("slot"),
                                     "pu_location_id").count()
            got = observed.selectExpr("floor(unix_timestamp(start)/300) slot","pu_location_id","count")
            report = dict(input_rows=data.count(), counted=got.agg(F.sum("count")).first()[0],
                          groups=got.count(), batches=len(query.recentProgress),
                          missing_or_wrong=reference.exceptAll(got).count(),
                          extra_or_wrong=got.exceptAll(reference).count(), elapsed_s=elapsed)
            print("BD31_WINDOW " + json.dumps(report), flush=True)
            if (report["batches"] < 2 or report["counted"] != report["input_rows"]
                    or report["missing_or_wrong"] or report["extra_or_wrong"]):
                raise RuntimeError("Window validation failed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
