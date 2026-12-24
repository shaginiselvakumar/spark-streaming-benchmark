"""Failure test: crash an engine while it is under steady load, start it again, and count what was lost
or repeated.

  1. generator sends at a fixed rate for --duration seconds
  2. at --kill-at the whole engine container is killed (SIGKILL, like a crashed pod)
  3. after --down seconds the container and the same job (same checkpoint / consumer group) are started again
  4. when the generator has finished and the engine has caught up, the output topic is compared with
     the events that were sent: missing, repeated, and how long the output stopped.

Delivery guarantees to expect: all engines are run at-least-once, so REPEATED events after a crash are
possible and are reported; MISSING events would be a real problem.

  python -m bd31.failure_test --engine spark-microbatch --cores 2 --rate 1000 --duration 150 --kill-at 40
"""
import argparse
import datetime as dt
import threading
import time
import uuid

from bd31.measure import analyze_records
from bd31.runner import append_row

FAIL_FIELDS = ["experiment_id", "started_utc", "engine", "mode", "instances", "rate", "kill_at_s", "down_s",
               "sent", "expected", "received_unique", "missing", "duplicates", "unparseable",
               "outage_ms", "restart_to_first_output_ms", "latency_p99_ms", "status", "notes"]


def outage_metrics(append_ts_ms: list[int], t_kill_ms: int, t_restart_ms: int) -> dict:
    """From the broker append times of the output records: how long the output stopped around the crash.
    outage_ms = first output after the crash - last output before it.
    restart_to_first_output_ms = first output after the crash - moment the restart was issued."""
    ts = sorted(append_ts_ms)
    before = [t for t in ts if t <= t_kill_ms]
    after = [t for t in ts if t >= t_restart_ms and t > t_kill_ms]
    if not before or not after:
        return {"outage_ms": None, "restart_to_first_output_ms": None}
    return {"outage_ms": after[0] - before[-1], "restart_to_first_output_ms": after[0] - t_restart_ms}


def run_failure_test(*, rate, duration_s, kill_at_s, down_s, generate, kill, restart, collect,
                     drain_s: float = 20.0, clock=time.time, sleep=time.sleep) -> dict:
    """Orchestrates the test. generate(rate, duration_s) -> stats with first_seq/last_seq/sent;
    kill() and restart() act on the engine; collect(stats) -> list of (append_ts_ms, value_bytes)."""
    holder = {}

    def gen():
        try:
            holder["stats"] = generate(rate, duration_s)
        except Exception as exc:            # reported below, not swallowed
            holder["error"] = exc

    th = threading.Thread(target=gen)
    th.start()
    sleep(kill_at_s)
    t_kill = clock()
    kill()
    sleep(down_s)
    t_restart = clock()
    restart()
    th.join()
    if "error" in holder:
        raise holder["error"]
    sleep(drain_s)
    stats = holder["stats"]
    records = collect(stats)
    m = analyze_records(records, stats.first_seq, stats.last_seq)
    import json
    times = []
    for ts, body in records:
        try:
            if stats.first_seq <= int(json.loads(body)["seq"]) <= stats.last_seq:
                times.append(ts)
        except (ValueError, TypeError, KeyError):
            continue
    m.update(outage_metrics(times, int(t_kill * 1000), int(t_restart * 1000)))
    m["sent"] = stats.sent
    m["recovered"] = m["outage_ms"] is not None
    return m


def main():
    import pandas as pd
    from bd31 import engines as eng, generator
    from bd31.kafka_admin import reset_topics
    from bd31.measure import read_topic
    from bd31.orchestrate import EngineProcess, wait_ready

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--engine", required=True, choices=list(eng.ENGINES))
    p.add_argument("--cores", type=int, default=2)
    p.add_argument("--rate", type=float, default=1000)
    p.add_argument("--duration", type=float, default=150, help="generator seconds; must outlast kill-at + restart time")
    p.add_argument("--kill-at", type=float, default=40)
    p.add_argument("--down", type=float, default=5)
    p.add_argument("--drain-s", type=float, default=30)
    p.add_argument("--partitions", type=int, default=None)
    p.add_argument("--input", default="data/processed/trips_clean.parquet")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--results", default="results/raw/failures.csv")
    p.add_argument("--ready-timeout", type=float, default=300)
    a = p.parse_args()

    engine = eng.get(a.engine)
    run_id = f"fail-{a.engine}-{a.cores}c-{dt.datetime.now():%Y%m%d-%H%M%S}"
    bodies = generator.build_bodies(pd.read_parquet(a.input))
    reset_topics(a.bootstrap, eng.partitions_for(a.engine, a.cores, a.partitions))
    proc = EngineProcess(engine, a.cores, run_id).start()
    row = {"experiment_id": uuid.uuid4().hex[:8], "started_utc": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
           "engine": engine.engine, "mode": engine.mode, "instances": a.cores, "rate": a.rate,
           "kill_at_s": a.kill_at, "down_s": a.down}
    try:
        wait_ready(a.bootstrap, "trips-in", "trips-out", timeout_s=a.ready_timeout)

        def generate(rate, dur):
            return generator.run(bodies, generator.KafkaSink(a.bootstrap, "trips-in"), rate, dur, first_seq=0)

        def collect(stats):
            return read_topic(a.bootstrap, "trips-out", stats.sent, timeout_s=60)

        m = run_failure_test(rate=a.rate, duration_s=a.duration, kill_at_s=a.kill_at, down_s=a.down,
                             generate=generate, kill=proc.kill, restart=proc.restart_after_kill,
                             collect=collect, drain_s=a.drain_s)
        row.update({k: m.get(k, "") for k in FAIL_FIELDS if k in m})
        row["latency_p99_ms"] = round(m["latency_p99_ms"], 1)
        row["status"] = "ok" if m["recovered"] else "no_recovery"
    except Exception as exc:
        row.update({"status": "failed", "notes": repr(exc)})
    finally:
        proc.stop()
    append_row(a.results, row, FAIL_FIELDS)
    print({k: row.get(k) for k in ("engine", "instances", "sent", "missing", "duplicates", "outage_ms",
                                   "restart_to_first_output_ms", "status", "notes")})


if __name__ == "__main__":
    main()
