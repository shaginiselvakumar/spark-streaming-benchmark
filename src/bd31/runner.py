"""Step-load experiment: raise the event rate step by step against an engine that is already
running, and record for each step whether the run was sustainable.

`find_capacity` is the search logic (pure, unit-tested). `kafka_step` is the real measurement
(generator + backlog sampling) and needs a running Kafka and engine.

Usage (engine already started, e.g. by scripts/40_run_spark.ps1):
    python -m bd31.runner --engine spark --mode micro-batch --instances 2 \
        --rates 500,1000,2000,4000 --step-duration 60 --results results/raw/runs.csv
"""
import argparse
import csv
import datetime as dt
import json
import threading
import time
import uuid
from pathlib import Path

CSV_FIELDS = [
    "experiment_id", "started_utc", "engine", "mode", "instances", "target_rate", "achieved_rate",
    "step_duration_s", "sustainable", "backlog_slope_eps", "final_backlog", "generator_behind",
    "sent", "missing", "duplicates", "latency_p50_ms", "latency_p99_ms", "status", "notes",
]


def find_capacity(run_step, rates, stop_after_failures: int = 1):
    """Try `rates` in ascending order. run_step(rate) -> dict with at least 'sustainable' (bool) and
    'status' ('ok' or 'failed'). Returns (capacity, rows): capacity is the highest rate that was
    sustainable before `stop_after_failures` unsustainable steps (None if even the lowest failed).
    Steps with status 'failed' (experiment error) are recorded but never counted as a capacity."""
    rows, capacity, failures = [], None, 0
    for rate in sorted(rates):
        row = run_step(rate)
        rows.append(row)
        if row.get("status") != "ok":
            continue
        if row["sustainable"] and not row.get("generator_behind", False):
            capacity = rate if capacity is None else max(capacity, rate)
            failures = 0
        else:
            failures += 1
            if failures >= stop_after_failures:
                break
    return capacity, rows


def kafka_step(args, rate, first_seq):
    """Run the generator for one step while sampling the backlog; return one result row."""
    from confluent_kafka import Consumer
    from bd31 import generator
    from bd31.backlog import Sample, is_sustainable, topic_end_offset_sum
    from bd31.measure import analyze_records, read_topic

    probe = Consumer({"bootstrap.servers": args.bootstrap, "group.id": "bd31-probe"})
    in_before = topic_end_offset_sum(probe, args.in_topic)
    out_before = topic_end_offset_sum(probe, args.out_topic)

    import pandas as pd
    bodies = generator.build_bodies(pd.read_parquet(args.input))
    sink = generator.KafkaSink(args.bootstrap, args.in_topic)
    result = {}

    def send():
        result["stats"] = generator.run(bodies, sink, rate, args.step_duration, first_seq)

    th = threading.Thread(target=send)
    t0 = time.time()
    th.start()
    samples = []
    while th.is_alive():
        time.sleep(1.0)
        samples.append(Sample(time.time() - t0,
                              topic_end_offset_sum(probe, args.in_topic) - in_before,
                              topic_end_offset_sum(probe, args.out_topic) - out_before))
    th.join()
    time.sleep(args.drain_s)          # let the engine finish what it already received
    stats = result["stats"]
    ok, det = is_sustainable(samples, rate, warmup_s=args.warmup)
    recs = read_topic(args.bootstrap, args.out_topic, stats.sent, timeout_s=args.drain_s + 30)
    first, last = stats.first_seq, stats.last_seq
    m = analyze_records(recs, first, last)
    probe.close()
    return {
        "achieved_rate": stats.achieved_rate, "step_duration_s": stats.duration_s, "sustainable": ok,
        "backlog_slope_eps": det.get("backlog_slope_eps"), "final_backlog": det.get("final_backlog"),
        "generator_behind": stats.generator_behind, "sent": stats.sent, "missing": m["missing"],
        "duplicates": m["duplicates"], "latency_p50_ms": round(m["latency_p50_ms"], 1),
        "latency_p99_ms": round(m["latency_p99_ms"], 1), "status": "ok", "notes": json.dumps(det),
    }


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--engine", required=True, help="label only: spark | flink | kstreams")
    p.add_argument("--mode", required=True, help="label only: micro-batch | continuous | -")
    p.add_argument("--instances", type=int, required=True, help="label only: cores given to the engine")
    p.add_argument("--rates", required=True, help="comma-separated events/s, e.g. 500,1000,2000")
    p.add_argument("--step-duration", type=float, default=60)
    p.add_argument("--warmup", type=float, default=15)
    p.add_argument("--drain-s", type=float, default=10)
    p.add_argument("--input", default="data/processed/trips_clean.parquet")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--in-topic", default="trips-in")
    p.add_argument("--out-topic", default="trips-out")
    p.add_argument("--results", default="results/raw/runs.csv")
    p.add_argument("--config", help="YAML file with default values for the options above")
    pre, _ = p.parse_known_args()
    if pre.config:
        import yaml
        cfg = yaml.safe_load(open(pre.config)) or {}
        for action in p._actions:                 # a value given in the YAML file satisfies a required option
            if action.dest in cfg:
                action.required = False
        p.set_defaults(**cfg)
    args = p.parse_args()

    rates = [float(r) for r in str(args.rates).split(",")]
    out = Path(args.results)
    out.parent.mkdir(parents=True, exist_ok=True)
    new_file = not out.exists()
    seq_cursor = [0]

    def run_step(rate):
        row = {"experiment_id": uuid.uuid4().hex[:8], "started_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
               "engine": args.engine, "mode": args.mode, "instances": args.instances, "target_rate": rate}
        try:
            res = kafka_step(args, rate, seq_cursor[0])
            seq_cursor[0] += res["sent"]
            row.update(res)
        except Exception as exc:                       # a failed experiment is recorded, never hidden
            row.update({"status": "failed", "sustainable": False, "notes": repr(exc)})
        with open(out, "a", newline="") as f:
            w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
            if new_file and f.tell() == 0:
                w.writeheader()
            w.writerow({k: row.get(k, "") for k in CSV_FIELDS})
        print(f"rate={rate:g} -> {row.get('status')} sustainable={row.get('sustainable')}", flush=True)
        return row

    capacity, _ = find_capacity(run_step, rates)
    print(f"highest sustainable rate: {capacity}")


if __name__ == "__main__":
    main()
