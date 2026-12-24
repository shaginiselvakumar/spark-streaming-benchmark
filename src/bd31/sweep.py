"""Run the benchmark for several engines, core counts and repetitions, or a single smoke test.

Every engine is started fresh (topics reset, new checkpoint), the step-load search is run, and the
engine is stopped again. Repetitions are the OUTER loop, so slow drift of the laptop (heat, background
load) is spread over all engines instead of favouring the one that ran first.

  smoke test (replaces the PowerShell smoke test):
      python -m bd31.sweep --smoke --engines spark-microbatch --cores 2 --rate 1000 --seconds 30
  full sweep (hours! start with --repeats 1 and 3 rates):
      python -m bd31.sweep --engines spark-microbatch,spark-continuous,flink,kstreams --cores 1,2,4 \
          --rates 500,1000,2000,4000 --repeats 1
"""
import argparse
import datetime as dt

from bd31 import engines as eng
from bd31.kafka_admin import reset_topics
from bd31.orchestrate import EngineProcess, wait_ready
from bd31.runner import StepRunner, find_capacity, make_cfg


def parse_list(text, cast=str):
    return [cast(x) for x in str(text).split(",") if x.strip()]


def run_one(engine_key, cores, repeat, args, rates=None, smoke_rate=None):
    engine = eng.get(engine_key)
    run_id = f"{engine_key}-{cores}c-r{repeat}-{dt.datetime.now():%Y%m%d-%H%M%S}"
    n = eng.partitions_for(engine_key, cores, args.partitions)
    reset_topics(args.bootstrap, n, args.in_topic, args.out_topic)
    proc = EngineProcess(engine, cores, run_id, trigger=args.trigger,
                         in_topic=args.in_topic, out_topic=args.out_topic).start()
    try:
        wait_ready(args.bootstrap, args.in_topic, args.out_topic, timeout_s=args.ready_timeout)
        cfg = make_cfg(bootstrap=args.bootstrap, in_topic=args.in_topic, out_topic=args.out_topic, input=args.input,
                       step_duration=args.seconds if smoke_rate else args.step_duration,
                       warmup=args.warmup, drain_s=args.drain_s)
        runner = StepRunner(cfg, engine.engine, engine.mode if engine.mode != "-" else "-", cores, args.results,
                            repeat, engine_container=engine.container, partitions=n, trigger=args.trigger)
        if smoke_rate:
            return runner(smoke_rate)
        capacity, _ = find_capacity(runner, rates)
        print(f"==> {engine_key} cores={cores} repeat={repeat}: highest sustainable rate = {capacity}", flush=True)
        return capacity
    finally:
        proc.stop()


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--engines", default="spark-microbatch", help=f"comma list of: {', '.join(eng.ENGINES)}")
    p.add_argument("--cores", default="1,2,4")
    p.add_argument("--rates", default="500,1000,2000,4000")
    p.add_argument("--repeats", type=int, default=1)
    p.add_argument("--smoke", action="store_true", help="one step at --rate for --seconds, then stop")
    p.add_argument("--rate", type=float, default=1000)
    p.add_argument("--seconds", type=float, default=30)
    p.add_argument("--step-duration", type=float, default=60)
    p.add_argument("--warmup", type=float, default=15)
    p.add_argument("--drain-s", type=float, default=10)
    p.add_argument("--partitions", type=int, default=None)
    p.add_argument("--trigger", default="1 second")
    p.add_argument("--ready-timeout", type=float, default=300)
    p.add_argument("--input", default="data/processed/trips_clean.parquet")
    p.add_argument("--bootstrap", default="localhost:9094")
    p.add_argument("--in-topic", default="trips-in")
    p.add_argument("--out-topic", default="trips-out")
    p.add_argument("--results", default="results/raw/runs.csv")
    args = p.parse_args()

    keys, cores_list, rates = parse_list(args.engines), parse_list(args.cores, int), parse_list(args.rates, float)
    failed = False
    for rep in range(1, args.repeats + 1):
        for key in keys:
            for cores in cores_list:
                try:
                    result = run_one(key, cores, rep, args, rates, args.rate if args.smoke else None)
                    if args.smoke and (result["status"] != "ok" or result["missing"] or result["duplicates"] or result["generator_behind"]):
                        failed = True
                except Exception as exc:        # one broken combination must not stop the whole sweep
                    failed = True
                    print(f"!! {key} cores={cores} repeat={rep} failed: {exc!r}", flush=True)


    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
