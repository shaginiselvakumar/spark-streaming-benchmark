"""Spark Structured Streaming job: Kafka (or a test source) -> transform -> Kafka (or console).

Modes
  micro-batch  default Structured Streaming engine, trigger = processing-time interval
  continuous   experimental continuous-processing engine, trigger = checkpoint interval

`--cores N` starts Spark as local[N]. On the laptop this N is the 'number of instances' that is
varied in the scalability experiments (see docs/DESIGN.md for the reasoning and its limits).

Examples
  spark-submit ... spark_job.py --mode micro-batch --source kafka --bootstrap kafka:9092 \
      --in-topic trips-in --out-topic trips-out --cores 2 --duration 120
  spark-submit ... spark_job.py --mode continuous --source rate --sink console --duration 15
"""
import argparse
import json
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from bd31.schema import EVENT_FIELDS
from bd31.transform import parse_and_transform


def rate_source_json(spark, rows_per_second: int):
    """Built-in 'rate' source turned into JSON events with the same layout as the generator's, so the
    same transform can be tested without Kafka."""
    r = spark.readStream.format("rate").option("rowsPerSecond", rows_per_second).option("numPartitions", 2).load()
    return r.select(F.to_json(F.struct(
        (F.col("timestamp").cast("double") * 1000).cast("long").alias("event_ts_ms"),
        F.col("value").alias("seq"),
        F.lit("2024-01-01 10:00:00").alias("pickup_ts"),
        F.lit("2024-01-01 10:20:00").alias("dropoff_ts"),
        F.lit(161).alias("pu_location_id"), F.lit(236).alias("do_location_id"),
        F.lit(1).alias("passenger_count"), F.lit(3.0).alias("trip_distance"),
        F.lit(15.0).alias("fare_amount"), F.lit(3.0).alias("tip_amount"),
        F.lit(21.0).alias("total_amount"), F.lit(1).alias("payment_type"),
    )).alias("value"))


def build_query(spark, args):
    if args.source == "kafka":
        reader = (spark.readStream.format("kafka")
                  .option("kafka.bootstrap.servers", args.bootstrap)
                  .option("subscribe", args.in_topic)
                  .option("startingOffsets", args.starting_offsets)
                  .option("failOnDataLoss", "false"))
        if args.mode == "micro-batch" and args.max_offsets_per_trigger:
            reader = reader.option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        raw = reader.load().select(F.col("value"))
    else:
        raw = rate_source_json(spark, args.rate)

    if args.workload == "window":
        from bd31.windows import stream_windows
        if args.mode != "micro-batch":
            raise ValueError("Window aggregation requires micro-batch")
        out = stream_windows(raw)
    else:
        out = parse_and_transform(raw)

    writer = out.writeStream
    if args.sink == "kafka":
        writer = (writer.format("kafka")
                  .option("kafka.bootstrap.servers", args.bootstrap)
                  .option("topic", args.out_topic))
    else:
        writer = writer.format("console").option("truncate", "false").option("numRows", 3)

    if args.mode == "continuous":
        writer = writer.trigger(continuous=args.trigger)
    else:
        writer = writer.trigger(processingTime=args.trigger)

    if args.checkpoint:
        writer = writer.option("checkpointLocation", args.checkpoint)
    return writer.start()


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["micro-batch", "continuous"], required=True)
    p.add_argument("--workload", choices=["map", "window"], default="map")
    p.add_argument("--source", choices=["kafka", "rate"], default="kafka")
    p.add_argument("--sink", choices=["kafka", "console"], default="kafka")
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--in-topic", default="trips-in")
    p.add_argument("--out-topic", default="trips-out")
    p.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    p.add_argument("--trigger", default="1 second",
                   help="micro-batch: processing-time interval ('0 seconds' = as fast as possible); "
                        "continuous: checkpoint interval")
    p.add_argument("--max-offsets-per-trigger", type=int, default=0, help="micro-batch only; 0 = unlimited")
    p.add_argument("--cores", type=int, default=1, help="Spark runs as local[cores]")
    p.add_argument("--checkpoint", default="", help="checkpoint directory (required for Kafka sink)")
    p.add_argument("--rate", type=int, default=100, help="rows/s for --source rate")
    p.add_argument("--duration", type=int, default=0, help="stop after N seconds (0 = run until stopped)")
    p.add_argument("--progress-file", default="", help="append query progress as JSON lines")
    args = p.parse_args(argv)

    if args.sink == "kafka" and not args.checkpoint:
        sys.exit("--checkpoint is required when the sink is Kafka")

    spark = (SparkSession.builder.appName(f"bd31-{args.mode}")
             .master(f"local[{args.cores}]")
             .config("spark.sql.shuffle.partitions", str(max(args.cores, 1)))
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    query = build_query(spark, args)
    print(f"[bd31] started: mode={args.mode} source={args.source} sink={args.sink} "
          f"cores={args.cores} trigger='{args.trigger}'", flush=True)

    deadline = time.time() + args.duration if args.duration else None
    last_batch = None
    progress_f = open(args.progress_file, "a") if args.progress_file else None
    try:
        while query.isActive and (deadline is None or time.time() < deadline):
            time.sleep(1)
            prog = query.lastProgress
            if prog and progress_f and prog.get("batchId") != last_batch:
                last_batch = prog.get("batchId")
                progress_f.write(json.dumps(prog) + "\n")
                progress_f.flush()
        if query.exception():
            print(f"[bd31] query failed: {query.exception()}", file=sys.stderr)
            return 1
    finally:
        query.stop()
        spark.stop()
        if progress_f:
            progress_f.close()
    print("[bd31] stopped", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
