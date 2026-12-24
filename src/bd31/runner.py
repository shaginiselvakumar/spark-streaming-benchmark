"""Step-load experiment: raise the event rate step by step against an engine that is already
running, and record for each step whether the run was sustainable.

`find_capacity` is the search logic (pure, unit-tested). `StepRunner` is the real measurement
(generator + backlog sampling + output check + optional CPU/memory sampling) and needs a running
Kafka and engine. `bd31.sweep` starts the engines for you; this module can also be used by hand.

Usage (engine already started):
    python -m bd31.runner --engine spark --mode micro-batch --instances 2 \
        --rates 500,1000,2000,4000 --step-duration 60 --engine-container bd31-spark
"""
import argparse
import csv
import datetime as dt
import json
import threading
import time
import uuid
from pathlib import Path
from types import SimpleNamespace

CSV_FIELDS = [
    "experiment_id", "started_utc", "engine", "mode", "instances", "repeat", "target_rate", "achieved_rate",
    "step_duration_s", "sustainable", "backlog_slope_eps", "final_backlog", "generator_behind",
    "sent", "missing", "duplicates", "latency_p50_ms", "latency_p99_ms",
    "cpu_mean_pct", "cpu_max_pct", "mem_mean_mb", "mem_max_mb", "status", "notes",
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


def append_row(path, row: dict, fields=CSV_FIELDS):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    write_header = not path.exists() or path.stat().st_size == 0
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if write_header:
            w.writeheader()
        w.writerow({k: row.get(k, "") for k in fields})


class StepRunner:
    """Callable: runner(rate) -> result row (also appended to the CSV). Keeps the running `seq` counter
    across steps so that every event of a session has a unique number."""

    def __init__(self, cfg, engine: str, mode: str, instances: int, csv_path, repeat: int = 1,
                 first_seq: int = 0, engine_container: str | None = None, partitions=None, trigger=None):
        self.partitions, self.trigger = partitions, trigger
        self.cfg, self.labels, self.csv_path = cfg, (engine, mode, instances), csv_path
        self.repeat, self.seq, self.container = repeat, first_seq, engine_container
        self._bodies = None

    def _load_bodies(self):
        if self._bodies is None:
            import pandas as pd
            from bd31 import generator
            self._bodies = generator.build_bodies(pd.read_parquet(self.cfg.input))
        return self._bodies

    def measure(self, rate: float) -> dict:
        from confluent_kafka import Consumer
        from bd31 import generator
        from bd31.backlog import Sample, is_sustainable, topic_end_offset_sum
        from bd31.measure import analyze_records, read_topic
        from bd31.resources import Sampler

        cfg = self.cfg
        probe = Consumer({"bootstrap.servers": cfg.bootstrap, "group.id": "bd31-probe"})
        try:
            in_before = topic_end_offset_sum(probe, cfg.in_topic)
            from confluent_kafka import TopicPartition
            ids = probe.list_topics(cfg.out_topic, timeout=10).topics[cfg.out_topic].partitions
            offsets = {i: probe.get_watermark_offsets(TopicPartition(cfg.out_topic, i), timeout=10)[1] for i in ids}
            out_before = sum(offsets.values())
            bodies = self._load_bodies()
            sink = generator.KafkaSink(cfg.bootstrap, cfg.in_topic)
            holder = {}
            def send():
                try:
                    holder["stats"] = generator.run(bodies, sink, rate, cfg.step_duration, self.seq)
                except Exception as exc:                # reported below as a failed step
                    holder["error"] = exc

            th = threading.Thread(target=send)
            sampler = Sampler(self.container).start() if self.container else None
            t0 = time.time()
            th.start()
            samples = []
            while th.is_alive():
                time.sleep(1.0)
                samples.append(Sample(time.time() - t0,
                                      topic_end_offset_sum(probe, cfg.in_topic) - in_before,
                                      topic_end_offset_sum(probe, cfg.out_topic) - out_before))
            th.join()
            res = sampler.stop() if sampler else {}
            if "error" in holder:
                raise holder["error"]
            time.sleep(cfg.drain_s)
            stats = holder["stats"]
            if stats.delivery_errors:
                raise RuntimeError(f"{stats.delivery_errors} input delivery errors")
            ok, det = is_sustainable(samples, rate, warmup_s=cfg.warmup)
            recs = read_topic(cfg.bootstrap, cfg.out_topic, stats.sent, timeout_s=cfg.drain_s + 30, offsets=offsets)
            m = analyze_records(recs, stats.first_seq, stats.last_seq)
            self.seq = stats.last_seq + 1
        finally:
            probe.close()
        return {
            "achieved_rate": stats.achieved_rate, "step_duration_s": stats.duration_s, "sustainable": ok and not (m["missing"] or m["duplicates"] or m["unparseable"]),
            "backlog_slope_eps": det.get("backlog_slope_eps"), "final_backlog": det.get("final_backlog"),
            "generator_behind": stats.generator_behind, "sent": stats.sent, "missing": m["missing"],
            "duplicates": m["duplicates"], "latency_p50_ms": round(m["latency_p50_ms"], 1),
            "latency_p99_ms": round(m["latency_p99_ms"], 1), "status": "ok", "notes": json.dumps(dict(det, partitions=self.partitions, trigger=self.trigger, unparseable=m["unparseable"])), **res,
        }

    def __call__(self, rate: float) -> dict:
        engine, mode, instances = self.labels
        row = {"experiment_id": uuid.uuid4().hex[:8],
               "started_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
               "engine": engine, "mode": mode, "instances": instances, "repeat": self.repeat, "target_rate": rate}
        try:
            row.update(self.measure(rate))
        except Exception as exc:                       # a failed experiment is recorded, never hidden
            row.update({"status": "failed", "sustainable": False, "notes": repr(exc)})
        append_row(self.csv_path, row)
        print(f"[{engine}/{mode} x{instances} rep{self.repeat}] rate={rate:g} -> {row.get('status')} "
              f"sustainable={row.get('sustainable')} missing={row.get('missing', '')} "
              f"dup={row.get('duplicates', '')} p99={row.get('latency_p99_ms', '')} ms", flush=True)
        return row


def make_cfg(**kw) -> SimpleNamespace:
    d = dict(bootstrap="localhost:9094", in_topic="trips-in", out_topic="trips-out",
             input="data/processed/trips_clean.parquet", step_duration=60.0, warmup=15.0, drain_s=10.0)
    d.update(kw)
    return SimpleNamespace(**d)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--engine", required=True, help="label only: spark | flink | kstreams")
    p.add_argument("--mode", required=True, help="label only: micro-batch | continuous | -")
    p.add_argument("--instances", type=int, required=True, help="label only: cores given to the engine")
    p.add_argument("--rates", required=True, help="comma-separated events/s, e.g. 500,1000,2000")
    p.add_argument("--repeat", type=int, default=1, help="label only: repetition number")
    p.add_argument("--step-duration", type=float, default=60)
    p.add_argument("--warmup", type=float, default=15)
    p.add_argument("--drain-s", type=float, default=10)
    p.add_argument("--input", default="data/processed/trips_clean.parquet")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--in-topic", default="trips-in")
    p.add_argument("--out-topic", default="trips-out")
    p.add_argument("--results", default="results/raw/runs.csv")
    p.add_argument("--engine-container", default="", help="container to sample CPU/memory from, e.g. bd31-spark")
    p.add_argument("--config", help="YAML file with default values for the options above")
    pre, _ = p.parse_known_args()
    if pre.config:
        import yaml
        cfg_file = yaml.safe_load(open(pre.config)) or {}
        for action in p._actions:                 # a value given in the YAML file satisfies a required option
            if action.dest in cfg_file:
                action.required = False
        p.set_defaults(**cfg_file)
    args = p.parse_args()

    rates = [float(r) for r in str(args.rates).split(",")]
    cfg = make_cfg(bootstrap=args.bootstrap, in_topic=args.in_topic, out_topic=args.out_topic, input=args.input,
                   step_duration=args.step_duration, warmup=args.warmup, drain_s=args.drain_s)
    runner = StepRunner(cfg, args.engine, args.mode, args.instances, args.results, args.repeat,
                        engine_container=args.engine_container or None)
    capacity, _ = find_capacity(runner, rates)
    print(f"highest sustainable rate: {capacity}")


if __name__ == "__main__":
    main()
